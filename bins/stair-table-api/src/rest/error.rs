// SPDX-License-Identifier: Apache-2.0
//! `TableError` and join faults to status, body, and hint.

use std::time::Duration;

use stair_table::{QueryFault, RecordFault, Refusal, RetryClass, TableError, Unsupported};

use axum::response::Response;
use stair_wire::{ErrorBody, header};

use super::reply::{JSON_CONTENT_TYPE, respond};

pub const SCHEMA_REVISION_HEADER: &str = header::SCHEMA_REVISION;
const OPERATORS: &str = "eq, neq, gt, gte, lt, lte, in, is, ilike";
const PREFER: &str = "return=minimal, return=representation, resolution=merge-duplicates";

pub struct ErrorContext {
    pub had_idempotency_key: bool,
}

pub enum JoinError {
    Panicked { commit_sent: bool },
    Cancelled,
}

pub struct ErrorResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: String,
}

pub fn to_response(refusal: &Refusal, cx: &ErrorContext) -> ErrorResponse {
    let error = &refusal.error;
    let mut headers = vec![("Content-Type".to_owned(), JSON_CONTENT_TYPE.to_owned())];
    if let Some(secs) = retry_after_secs(error) {
        headers.push(("Retry-After".to_owned(), secs.to_string()));
    }
    if *error == TableError::ReadOnlyTable {
        headers.push(("Allow".to_owned(), "GET".to_owned()));
    }
    if *error == TableError::Unauthenticated {
        headers.push(("WWW-Authenticate".to_owned(), "Bearer".to_owned()));
    }
    if let Some(revision) = refusal.schema_revision {
        headers.push((SCHEMA_REVISION_HEADER.to_owned(), revision.to_string()));
    }
    let retry_after_ms = retry_after_ms(error);
    ErrorResponse {
        status: status_of(error),
        headers,
        body: error_json(
            error.code(),
            message_of(error),
            details_of(error).as_deref(),
            &hint_of(error, cx),
            retryable_text(error.retry()),
            retry_after_ms,
        ),
    }
}

/// A refusal the route layer raises before any handler runs.
pub fn early_response(error: TableError) -> Response {
    let response = to_response(
        &plain(error),
        &ErrorContext {
            had_idempotency_key: false,
        },
    );
    respond(response.status, response.headers, response.body)
}

/// An `Access` or source route under `off` (D9, P14.6): 403, and the hint says how to turn the
/// routes on.
pub(crate) fn access_needs_enforce() -> Response {
    let error = TableError::Unauthorized;
    json_refusal(
        403,
        &error,
        message_of(&error),
        "Member, access and source routes need STAIR_AUTH_MODE=enforce.",
    )
}

/// `POST` of the execution log in a build with no source and webhook logs (P21.1 D10).
pub(super) fn log_edition() -> Response {
    let error = TableError::NotInThisEdition {
        feature: "source and webhook logs",
    };
    json_refusal(
        status_of(&error),
        &error,
        "This server's edition does not serve source or webhook logs.",
        "Function, workflow and database sink entries are logged without a post.",
    )
}

/// 404 for a method and path no route serves, so it never reads as a missing table.
pub(super) fn no_route() -> Response {
    json_refusal(
        404,
        &TableError::NotFound,
        "No route serves this path.",
        "Check the path. Data routes start /v1/orgs/<org>/.",
    )
}

/// 404 for a caller with no access to the organization. It reads the same for an org that does
/// not exist, so it tells a stranger nothing but their own name.
pub(crate) fn no_access(principal: &str, memberships: bool) -> Response {
    let hint = if memberships && principal.starts_with("service:") {
        // A key is a member from its create, so adding a member gives it nothing (P13.10).
        "This secret holds no rights here. Mint a new secret of the key, or create the key."
            .to_owned()
    } else if memberships {
        format!(
            "An org admin gives access: stair access member set {principal} member --group readers"
        )
    } else {
        "Use a token that has a role in this organization.".to_owned()
    };
    json_refusal(
        404,
        &TableError::NotFound,
        &format!("The organization was not found, or {principal} has no access to it."),
        &format!("A project goes by its id, not its name (`stair project list`). {hint}"),
    )
}

/// 404 for a run id the org has no run of (P12.46 SA10).
pub(super) fn no_run() -> Response {
    json_refusal(
        404,
        &TableError::NotFound,
        "The run was not found.",
        "GET /v1/orgs/<org>/runs lists the runs. A finished run stays 7 days.",
    )
}

/// 409 for a cancel of a run that is not `pending`.
pub(super) fn run_not_pending(status: &str) -> Response {
    json_refusal(
        409,
        &TableError::Conflict,
        &format!("The run is {status}, so it cannot be canceled."),
        "Only a pending run can be canceled.",
    )
}

/// `invalid_filter` whose hint names the query keys and values the route takes.
pub(super) fn invalid_filter(expected: &str) -> Response {
    let error = TableError::InvalidQuery {
        fault: QueryFault::UnknownOperator,
    };
    json_refusal(400, &error, message_of(&error), expected)
}

/// `invalid_record` whose hint names the fields and values the route takes.
pub fn invalid_body(expected: &str) -> Response {
    let error = body_shape();
    json_refusal(400, &error, message_of(&error), expected)
}

fn json_refusal(status: u16, error: &TableError, message: &str, hint: &str) -> Response {
    let body = error_json(
        error.code(),
        message,
        None,
        hint,
        retryable_text(error.retry()),
        None,
    );
    respond(
        status,
        vec![("Content-Type".to_owned(), JSON_CONTENT_TYPE.to_owned())],
        body,
    )
}

pub fn refusal_from_join(err: JoinError) -> Refusal {
    let error = match err {
        JoinError::Panicked { commit_sent: false } => TableError::Unavailable {
            retry_after: Duration::from_secs(1),
        },
        JoinError::Panicked { commit_sent: true } | JoinError::Cancelled => {
            TableError::OutcomeUnknown
        }
    };
    plain(error)
}

pub(super) fn excluded() -> TableError {
    TableError::NotSupported {
        what: Unsupported::Excluded,
    }
}

pub(super) fn body_shape() -> TableError {
    TableError::InvalidRecord {
        row: None,
        reason: RecordFault::BodyShape,
    }
}

/// A refusal raised before any table is resolved: no revision, no token read.
pub(super) fn plain(error: TableError) -> Refusal {
    Refusal {
        error,
        schema_revision: None,
        token_decoded: false,
    }
}

/// A4-D10's hint, for the data routes and the org-config refusal alike.
pub(crate) const OVER_LIMIT_HINT: &str = "This installation holds more than one org. Drop or destroy all but one, or run stair Enterprise.";

pub(super) fn status_of(error: &TableError) -> u16 {
    match error {
        TableError::InvalidRecord {
            reason: RecordFault::MediaType,
            ..
        } => 415,
        TableError::InvalidRecord {
            reason: RecordFault::TooLarge { .. },
            ..
        } => 413,
        TableError::OutcomeUnknown => 504,
        TableError::Unavailable { .. }
        | TableError::NotReady { .. }
        | TableError::TokenAhead
        | TableError::Backpressure { .. }
        | TableError::ReadTooLong
        | TableError::NotEnoughReplicas
        | TableError::InstanceOverLimit => 503,
        TableError::TxnConflict
        | TableError::KeyExists
        | TableError::IdempotencyKeyReused
        | TableError::StaleSchema { .. }
        | TableError::Conflict
        | TableError::VersionConflict { .. }
        | TableError::ImmutableField { .. }
        | TableError::StaleToken
        | TableError::CrossOwnerRefused
        | TableError::Retired
        | TableError::SourceIdTaken => 409,
        TableError::NotSupported { .. } => 501,
        TableError::NotFound
        | TableError::FunctionNotFound
        | TableError::NotInThisEdition { .. } => 404,
        TableError::ReadOnlyViolation | TableError::ReadOnlyTable => 405,
        TableError::Unauthorized | TableError::McpOff => 403,
        TableError::Unauthenticated => 401,
        TableError::InvalidQuery { .. }
        | TableError::InvalidRecord { .. }
        | TableError::NotLakeTable
        | TableError::FunctionFailed { .. } => 400,
        TableError::NotSingular { .. } => 406,
        TableError::TailLost { .. } => 500,
    }
}

/// A fixed phrase per code, except `function_failed`, which answers the text the function raised.
fn message_of(error: &TableError) -> &str {
    if let TableError::FunctionFailed { message } = error {
        return message;
    }
    match error.code() {
        "outcome_unknown" => "The outcome of the write is not known.",
        "unavailable" => "The service is temporarily unavailable.",
        "not_enough_replicas" => "The log did not reach a durable replica count.",
        "not_ready" => "The table is not ready.",
        "table_retired" => "This table is retired and read-only. Declare a new table to write.",
        "table_read_only" => "This table is written only by its owner.",
        "token_ahead" => "The token is ahead of applied progress.",
        "txn_conflict" => "The transaction conflicted with another writer.",
        "key_exists" => "A row with this key already exists.",
        "idempotency_key_reused" => "This Idempotency-Key was used with a different request.",
        "stale_schema" => "The table schema has changed.",
        "conflict" => "The write conflicts with an existing constraint.",
        "version_conflict" => "The declaration version has changed.",
        "immutable_field" => "That declaration field cannot change.",
        "stale_token" => "The token is not valid for this table.",
        "cross_owner_refused" => "This operation is not allowed on this table.",
        "not_supported" => "The request is not supported.",
        "not_found" => "The table was not found.",
        "unauthorized" => "The caller is not allowed to perform this operation.",
        "unauthenticated" => "The request carries no valid credential.",
        "mcp_off" => "An admin of this organization has turned off the hosted MCP server.",
        "invalid_filter" => "The query is invalid.",
        "invalid_record" => "The request body is invalid.",
        "not_singular" => "The result was not exactly one row.",
        "backpressure" => "The table is under backpressure.",
        "tail_lost" => "The log tail was lost.",
        "read_too_long" => "The read waited too long.",
        "not_lake_table" => "The table is not a Lake table.",
        "source_id_taken" => "This source id is already in use.",
        "source_not_in_this_edition" => "Sources are not available in this edition.",
        "instance_over_limit" => "This installation holds more than one org.",
        "PGRST202" => "The function was not found, or its arguments do not match.",
        "25006" => "The function writes, and a GET runs read-only.",
        other => other,
    }
}

fn details_of(error: &TableError) -> Option<String> {
    match error {
        TableError::InvalidQuery {
            fault: QueryFault::Malformed { position },
        } => Some(position.to_string()),
        TableError::InvalidQuery {
            fault: QueryFault::LimitExceeded { limit, n },
        } => Some(format!("{limit}={n}")),
        TableError::InvalidRecord {
            reason: RecordFault::TooLarge { limit },
            ..
        } => Some(format!("max_body_bytes={limit}")),
        TableError::InvalidRecord {
            reason: RecordFault::NulText { column },
            ..
        } => Some(column.clone()),
        TableError::InvalidRecord { row: Some(row), .. } => Some(row.to_string()),
        _ => None,
    }
}

fn hint_of(error: &TableError, cx: &ErrorContext) -> String {
    match error {
        TableError::InvalidQuery {
            fault: QueryFault::UnknownColumn { declared },
        }
        | TableError::InvalidRecord {
            reason: RecordFault::UnknownColumn { declared },
            ..
        } => unknown_column_hint(declared),
        TableError::InvalidQuery {
            fault: QueryFault::TypeMismatch {
                operator,
                column_type,
            },
        } => format!(
            "Operator {operator} does not apply to a {column_type} column. describe lists each column's operators."
        ),
        TableError::InvalidQuery {
            fault: QueryFault::UnknownOperator,
        } => format!("Unknown token. Operators: {OPERATORS}. Prefer items: {PREFER}."),
        TableError::InvalidQuery {
            fault: QueryFault::Malformed { position },
        } => format!(
            "Malformed filter near position {position}. Use column=op.value, or or=(col.op.value,col.op.value)."
        ),
        TableError::InvalidQuery {
            fault: QueryFault::FilterRequired,
        } => "PATCH and DELETE need a filter, for example id=eq.1.".to_owned(),
        TableError::InvalidQuery {
            fault: QueryFault::LimitExceeded { limit, n },
        } => format!("{limit} is {n}. Send a smaller request."),
        TableError::InvalidQuery {
            fault: QueryFault::NotFilterable,
        } => "Result filters apply only to a function that returns rows and does not write. Send the arguments alone.".to_owned(),
        TableError::InvalidQuery {
            fault: QueryFault::SqlSyntax,
        } => "Send one SQL SELECT.".to_owned(),
        TableError::InvalidQuery {
            fault: QueryFault::SqlMultipleStatements,
        } => "Send exactly one statement.".to_owned(),
        TableError::InvalidQuery {
            fault: QueryFault::SqlQualifiedName,
        } => "Use unqualified table and column names.".to_owned(),
        TableError::InvalidQuery {
            fault: QueryFault::NoTable,
        } => "Name at least one table in FROM.".to_owned(),
        TableError::InvalidQuery {
            fault: QueryFault::BadParameter,
        } => "Send one parameter for every :name marker, each used, with a value that fits its type.".to_owned(),
        TableError::InvalidRecord {
            reason: RecordFault::BodyShape,
            ..
        } => "Send one JSON object, or a non-empty array of objects with the same keys and scalar values.".to_owned(),
        TableError::InvalidRecord {
            reason: RecordFault::BadType,
            ..
        } => "A value does not fit its column type. describe lists the types; details names the row.".to_owned(),
        TableError::InvalidRecord {
            reason: RecordFault::NulText { column },
            ..
        } => format!(
            "Column {column} holds a NUL character (U+0000), which text columns cannot store. Remove it."
        ),
        TableError::InvalidRecord {
            reason: RecordFault::BadTimestamp { column },
            ..
        } => format!(
            "Column {column} takes an ISO 8601 date-time such as 2026-12-21T21:29:50Z, or integer microseconds since 1970."
        ),
        TableError::InvalidRecord {
            reason: RecordFault::MediaType,
            ..
        } => "Send the body with Content-Type: application/json.".to_owned(),
        TableError::InvalidRecord {
            reason: RecordFault::TooLarge { limit },
            ..
        } => format!("The body is over max_body_bytes ({limit} bytes). Send fewer rows per request."),
        TableError::InvalidRecord {
            reason: RecordFault::BadKey,
            ..
        } => "Idempotency-Key is 1 to 128 characters of A-Z a-z 0-9 . _ : -. Stair-Schema-Revision is a decimal integer from describe.".to_owned(),
        TableError::FunctionNotFound => {
            "No function of this name takes these arguments. Send every parameter that has no default, and no others."
                .to_owned()
        }
        TableError::ReadOnlyViolation => {
            "This function writes. Call it with POST.".to_owned()
        }
        TableError::NotFound => {
            "No such table in this organization. GET /v1/orgs/<org>/tables lists the tables."
                .to_owned()
        }
        TableError::NotSupported {
            what: Unsupported::Deferred(_),
        } => "Not available in REST v1. describe lists what this table accepts.".to_owned(),
        TableError::NotSupported {
            what: Unsupported::Excluded,
        } => "Not supported for this request. describe lists what this table accepts.".to_owned(),
        TableError::NotSupported {
            what: Unsupported::ReadOnlySql,
        } => "This route is read-only: write through the table routes.".to_owned(),
        TableError::NotSupported {
            what: Unsupported::Unmirrored { table },
        } => format!(
            "Table {table} has no Iceberg mirror, so it cannot join a Lake table. Query it alone."
        ),
        TableError::NotSupported {
            what: Unsupported::SchemaChange,
        } => "Schema changes are not available over REST in Stage 1. Change the schema with ApplyOrgDocument.".to_owned(),
        TableError::KeyExists => {
            "A row with this key exists. Use Prefer: resolution=merge-duplicates to update it, or PATCH.".to_owned()
        }
        TableError::Conflict => {
            "The write breaks a unique or foreign-key rule. Retrying it unchanged fails again."
                .to_owned()
        }
        TableError::IdempotencyKeyReused => {
            "This Idempotency-Key went with a different request. Repeat a key only for an exact retry.".to_owned()
        }
        TableError::StaleSchema { current_revision } => format!(
            "The table changed. Call describe, adapt, then retry with Stair-Schema-Revision {current_revision}."
        ),
        TableError::StaleToken => {
            "Stair-Token is not for this table. Drop it, or use a token from a reply for this table.".to_owned()
        }
        TableError::OutcomeUnknown if cx.had_idempotency_key => {
            "The write may have been applied. Repeat the same request with the same Idempotency-Key to get the stored result.".to_owned()
        }
        TableError::OutcomeUnknown => {
            "The write may have been applied. Read the affected rows before you send it again."
                .to_owned()
        }
        TableError::Unavailable { retry_after }
        | TableError::Backpressure { retry_after } => {
            request_retry_hint(Some(*retry_after))
        }
        TableError::NotReady { .. } | TableError::TokenAhead | TableError::ReadTooLong => {
            request_retry_hint(None)
        }
        TableError::NotEnoughReplicas => lake_retry_hint(None),
        TableError::TxnConflict => {
            "Another write deadlocked with this one and the reruns ran out. Read the rows again, then send a fresh request.".to_owned()
        }
        TableError::Retired => {
            "This table is retired and read-only. Declare a new table to write.".to_owned()
        }
        TableError::ReadOnlyTable => {
            "Only the owner of this table writes it. Read it with GET."
                .to_owned()
        }
        TableError::CrossOwnerRefused | TableError::Unauthorized => {
            "This operation is not allowed on this table.".to_owned()
        }
        TableError::Unauthenticated => "Send a valid bearer token.".to_owned(),
        TableError::McpOff => "Ask an admin of the organization to turn it on.".to_owned(),
        TableError::VersionConflict { .. } | TableError::ImmutableField { .. } => {
            "Stage 2 error; no Stage 1 route raises it.".to_owned()
        }
        TableError::NotSingular { .. } => {
            "The request must match exactly one row. Narrow the filter.".to_owned()
        }
        TableError::TailLost { .. } | TableError::NotLakeTable => {
            "Stage 2 error; no Stage 1 route raises it.".to_owned()
        }
        TableError::SourceIdTaken => {
            "Another creator or spec holds this source id. Resend with the same creator and spec, or use a new id.".to_owned()
        }
        TableError::NotInThisEdition { .. } => {
            "This server's edition does not serve sources.".to_owned()
        }
        TableError::InstanceOverLimit => OVER_LIMIT_HINT.to_owned(),
        TableError::FunctionFailed { .. } => {
            "The function refused the call and rolled it back. Fix what the message names before you send it again.".to_owned()
        }
    }
}

fn unknown_column_hint(declared: &[String]) -> String {
    let n = declared.len();
    let columns = declared.join(", ");
    format!(
        "Unknown column. First {n} declared columns: {columns}. Call describe for the full list, types and operators."
    )
}

fn request_retry_hint(retry_after: Option<Duration>) -> String {
    format!(
        "Temporary failure. Retry the same request after {}, with the same Idempotency-Key if you sent one.",
        retry_after_text(retry_after)
    )
}

fn lake_retry_hint(retry_after: Option<Duration>) -> String {
    format!(
        "Temporary failure. Send the same row again after {}.",
        retry_after_text(retry_after)
    )
}

fn retry_after_text(retry_after: Option<Duration>) -> String {
    match retry_after {
        Some(d) if !d.is_zero() => format!("{} ms", d.as_millis()),
        _ => "a short delay".to_owned(),
    }
}

fn retry_after_ms(error: &TableError) -> Option<u128> {
    match error {
        TableError::Unavailable { retry_after } | TableError::Backpressure { retry_after } => {
            Some(retry_after.as_millis())
        }
        _ => None,
    }
}

fn retry_after_secs(error: &TableError) -> Option<u64> {
    let ms = retry_after_ms(error)?;
    Some(ms.div_ceil(1000) as u64)
}

pub(super) fn retryable_text(class: RetryClass) -> &'static str {
    class.as_str()
}

pub(crate) fn error_json(
    code: &str,
    message: &str,
    details: Option<&str>,
    hint: &str,
    retryable: &str,
    retry_after_ms: Option<u128>,
) -> String {
    let body = ErrorBody {
        code: code.to_owned(),
        message: message.to_owned(),
        details: details.map(str::to_owned),
        hint: hint.to_owned(),
        // Every caller passes one of the four class texts; an unknown one fails closed.
        retryable: RetryClass::parse(retryable).unwrap_or(RetryClass::No),
        retry_after_ms: retry_after_ms.map(|ms| u64::try_from(ms).unwrap_or(u64::MAX)),
    };
    serde_json::to_string(&body).expect("an error body always serializes")
}

/// `405 PGRST101`: a function route takes `GET` and `POST` only.
pub(super) fn method_not_allowed() -> ErrorResponse {
    not_allowed(
        "This method is not allowed on a function.",
        "Call a function with GET or POST.",
    )
}

/// `405 PGRST101`: the log route takes `GET` and `POST` only.
pub(super) fn log_method_not_allowed() -> ErrorResponse {
    not_allowed(
        "This method is not allowed on the log.",
        "Read the log with GET; post entries with POST.",
    )
}

fn not_allowed(message: &str, hint: &str) -> ErrorResponse {
    ErrorResponse {
        status: 405,
        headers: vec![
            ("Content-Type".to_owned(), JSON_CONTENT_TYPE.to_owned()),
            ("Allow".to_owned(), "GET, POST".to_owned()),
        ],
        body: error_json("PGRST101", message, None, hint, "no", None),
    }
}

pub(crate) fn json_escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use stair_table::{DeclField, Feature, NotReadyReason, TailLostReason};

    use super::*;

    fn cx(had_key: bool) -> ErrorContext {
        ErrorContext {
            had_idempotency_key: had_key,
        }
    }

    fn reply(error: TableError) -> ErrorResponse {
        to_response(
            &Refusal {
                error,
                schema_revision: Some(7),
                token_decoded: false,
            },
            &cx(false),
        )
    }

    fn mapping_rows() -> Vec<(TableError, u16, &'static str, &'static str)> {
        vec![
            (
                TableError::OutcomeUnknown,
                504,
                "outcome_unknown",
                "with_care",
            ),
            (
                TableError::Unavailable {
                    retry_after: Duration::from_secs(1),
                },
                503,
                "unavailable",
                "yes",
            ),
            (
                TableError::NotEnoughReplicas,
                503,
                "not_enough_replicas",
                "yes",
            ),
            (
                TableError::NotReady {
                    reason: NotReadyReason::InPlaceChange,
                },
                503,
                "not_ready",
                "yes",
            ),
            (TableError::TokenAhead, 503, "token_ahead", "yes"),
            (TableError::TxnConflict, 409, "txn_conflict", "not_as_sent"),
            (TableError::KeyExists, 409, "key_exists", "no"),
            (
                TableError::IdempotencyKeyReused,
                409,
                "idempotency_key_reused",
                "no",
            ),
            (
                TableError::StaleSchema {
                    current_revision: 9,
                },
                409,
                "stale_schema",
                "not_as_sent",
            ),
            (TableError::Conflict, 409, "conflict", "no"),
            (
                TableError::VersionConflict { current_version: 1 },
                409,
                "version_conflict",
                "not_as_sent",
            ),
            (
                TableError::ImmutableField {
                    field: DeclField::Owner,
                },
                409,
                "immutable_field",
                "no",
            ),
            (TableError::StaleToken, 409, "stale_token", "not_as_sent"),
            (
                TableError::CrossOwnerRefused,
                409,
                "cross_owner_refused",
                "no",
            ),
            (
                TableError::NotSupported {
                    what: Unsupported::Excluded,
                },
                501,
                "not_supported",
                "no",
            ),
            (TableError::Retired, 409, "table_retired", "no"),
            (TableError::ReadOnlyTable, 405, "table_read_only", "no"),
            (TableError::NotFound, 404, "not_found", "no"),
            (TableError::Unauthorized, 403, "unauthorized", "no"),
            (TableError::McpOff, 403, "mcp_off", "no"),
            (TableError::Unauthenticated, 401, "unauthenticated", "no"),
            (
                TableError::InvalidQuery {
                    fault: QueryFault::UnknownOperator,
                },
                400,
                "invalid_filter",
                "no",
            ),
            (
                TableError::InvalidRecord {
                    row: None,
                    reason: RecordFault::BodyShape,
                },
                400,
                "invalid_record",
                "no",
            ),
            (
                TableError::NotSingular { rows: 2 },
                406,
                "not_singular",
                "no",
            ),
            (
                TableError::Backpressure {
                    retry_after: Duration::from_millis(500),
                },
                503,
                "backpressure",
                "yes",
            ),
            (
                TableError::TailLost {
                    reason: TailLostReason::Trimmed,
                },
                500,
                "tail_lost",
                "no",
            ),
            (TableError::ReadTooLong, 503, "read_too_long", "yes"),
            (TableError::NotLakeTable, 400, "not_lake_table", "no"),
            (
                sql_fault(QueryFault::SqlSyntax),
                400,
                "invalid_filter",
                "no",
            ),
            (
                sql_fault(QueryFault::SqlMultipleStatements),
                400,
                "invalid_filter",
                "no",
            ),
            (
                sql_fault(QueryFault::SqlQualifiedName),
                400,
                "invalid_filter",
                "no",
            ),
            (
                TableError::NotSupported {
                    what: Unsupported::ReadOnlySql,
                },
                501,
                "not_supported",
                "no",
            ),
            (TableError::SourceIdTaken, 409, "source_id_taken", "no"),
            (
                TableError::NotInThisEdition { feature: "sources" },
                404,
                "source_not_in_this_edition",
                "no",
            ),
        ]
    }

    fn sql_fault(fault: QueryFault) -> TableError {
        TableError::InvalidQuery { fault }
    }

    #[test]
    fn function_failed_answers_400_with_the_raised_message() {
        let got = reply(TableError::FunctionFailed {
            message: "out of stock".into(),
        });
        assert_eq!(got.status, 400);
        for part in [
            "\"code\":\"function_failed\"",
            "\"message\":\"out of stock\"",
            "\"retryable\":\"no\"",
        ] {
            assert!(got.body.contains(part), "{part} {}", got.body);
        }
        let other = reply(sql_fault(QueryFault::SqlSyntax));
        assert!(
            other.body.contains("\"message\":\"The query is invalid.\""),
            "{}",
            other.body
        );
    }

    #[test]
    fn every_mapping_row_has_status_code_hint_and_revision_header() {
        for (error, status, code, retryable) in mapping_rows() {
            let got = reply(error.clone());
            assert_eq!(got.status, status, "{code}");
            assert!(got.body.contains(&format!("\"code\":\"{code}\"")), "{code}");
            assert!(
                got.body.contains(&format!("\"retryable\":\"{retryable}\"")),
                "{code}"
            );
            let hint = hint_of(&error, &cx(false));
            assert!(!hint.is_empty(), "{code}");
            assert!(got.body.contains(&json_escape(&hint)), "{code}");
            assert!(
                got.headers
                    .iter()
                    .any(|(k, v)| k == SCHEMA_REVISION_HEADER && v == "7"),
                "{code}"
            );
        }
        let schema = reply(TableError::NotSupported {
            what: Unsupported::SchemaChange,
        });
        assert_eq!(schema.status, 501);
        assert!(schema.body.contains(
            "Schema changes are not available over REST in Stage 1. Change the schema with ApplyOrgDocument."
        ));
        let deferred = hint_of(
            &TableError::NotSupported {
                what: Unsupported::Deferred(Feature::Range),
            },
            &cx(false),
        );
        assert_eq!(
            deferred,
            "Not available in REST v1. describe lists what this table accepts."
        );
        assert!(!deferred.contains("SchemaChange"));
    }

    #[test]
    fn hints_omit_poison_and_cap_declared_columns() {
        let poison = "POISON_DROP";
        let unknown = TableError::InvalidRecord {
            row: Some(0),
            reason: RecordFault::UnknownColumn {
                declared: (0..21).map(|i| format!("c{i}")).take(20).collect(),
            },
        };
        let got = to_response(
            &Refusal {
                error: unknown,
                schema_revision: None,
                token_decoded: false,
            },
            &cx(false),
        );
        assert!(!got.body.contains(poison));
        assert!(got.body.contains("First 20 declared columns: c0, c1"));
        assert!(!got.body.contains("c20"));

        let poisoned_query = TableError::InvalidQuery {
            fault: QueryFault::UnknownOperator,
        };
        let body = to_response(
            &Refusal {
                error: poisoned_query,
                schema_revision: None,
                token_decoded: false,
            },
            &cx(false),
        )
        .body;
        assert!(!body.contains(poison));
    }

    #[test]
    fn join_error_and_key_aware_outcome_unknown() {
        let before = refusal_from_join(JoinError::Panicked { commit_sent: false });
        assert!(matches!(before.error, TableError::Unavailable { .. }));
        let after = refusal_from_join(JoinError::Panicked { commit_sent: true });
        assert_eq!(after.error, TableError::OutcomeUnknown);
        let cancel = refusal_from_join(JoinError::Cancelled);
        assert_eq!(cancel.error, TableError::OutcomeUnknown);
        let with_key = hint_of(&TableError::OutcomeUnknown, &cx(true));
        assert!(with_key.contains("Idempotency-Key"));
        let no_key = hint_of(&TableError::OutcomeUnknown, &cx(false));
        assert!(no_key.contains("Read the affected rows"));
    }

    /// Timestamp input D-TS5: the refusal names the row, the column and both accepted forms.
    #[test]
    fn a_bad_timestamp_names_the_row_column_and_forms() {
        let response = reply(TableError::InvalidRecord {
            row: Some(2),
            reason: RecordFault::BadTimestamp {
                column: "painted_at".into(),
            },
        });

        assert_eq!(response.status, 400);
        for part in [
            "\"code\":\"invalid_record\"",
            "\"details\":\"2\"",
            "Column painted_at takes an ISO 8601 date-time",
            "integer microseconds since 1970",
        ] {
            assert!(response.body.contains(part), "{part} {}", response.body);
        }
    }

    #[test]
    fn table_read_only_allows_get_and_names_the_owner() {
        let response = reply(TableError::ReadOnlyTable);

        assert_eq!(response.status, 405);
        assert!(
            response
                .headers
                .contains(&("Allow".to_owned(), "GET".to_owned()))
        );
        assert!(
            response.body.contains("Only the owner"),
            "{}",
            response.body
        );
        let other = reply(TableError::Retired);
        assert!(other.headers.iter().all(|(name, _)| name != "Allow"));
    }

    /// The text the pre-AM-3 `format!` in `error_json` wrote for the same arguments (PD15).
    #[test]
    fn error_body_bytes_match_the_format_text() {
        assert_eq!(
            error_json(
                "backpressure",
                "Too busy.",
                None,
                "Retry after the delay.",
                "yes",
                Some(250),
            ),
            r#"{"code":"backpressure","message":"Too busy.","details":null,"hint":"Retry after the delay.","retryable":"yes","retry_after_ms":250}"#
        );
        assert_eq!(
            error_json(
                "invalid_filter",
                "Say \"no\"",
                Some("a\\b\nc\td\u{1}"),
                "Fix it.",
                "not_as_sent",
                None,
            ),
            r#"{"code":"invalid_filter","message":"Say \"no\"","details":"a\\b\nc\td\u0001","hint":"Fix it.","retryable":"not_as_sent","retry_after_ms":null}"#
        );
    }

    /// V70: the credential layer's refusal, which every route class renders (`early_response`).
    fn early(error: TableError) -> ErrorResponse {
        to_response(
            &plain(error),
            &ErrorContext {
                had_idempotency_key: false,
            },
        )
    }

    #[test]
    fn mcp_off_renders_403_in_the_body_shape_of_unauthorized() {
        let off = early(TableError::McpOff);
        assert_eq!(off.status, 403);
        assert_eq!(
            off.body,
            r#"{"code":"mcp_off","message":"An admin of this organization has turned off the hosted MCP server.","details":null,"hint":"Ask an admin of the organization to turn it on.","retryable":"no","retry_after_ms":null}"#
        );
        let refused = early(TableError::Unauthorized);
        assert_eq!(off.headers, refused.headers);
        let keys = |body: &str| -> Vec<String> {
            let value: serde_json::Value = serde_json::from_str(body).expect("json");
            let mut keys: Vec<_> = value.as_object().expect("object").keys().cloned().collect();
            keys.sort();
            keys
        };
        assert_eq!(keys(&off.body), keys(&refused.body));
    }

    #[test]
    fn mcp_off_leaves_the_unauthorized_body_unchanged() {
        assert_eq!(
            early(TableError::Unauthorized).body,
            r#"{"code":"unauthorized","message":"The caller is not allowed to perform this operation.","details":null,"hint":"This operation is not allowed on this table.","retryable":"no","retry_after_ms":null}"#
        );
    }

    #[test]
    fn error_body_bytes_of_a_refusal_keep_their_order() {
        let got = reply(TableError::OutcomeUnknown);
        assert_eq!(
            got.body,
            r#"{"code":"outcome_unknown","message":"The outcome of the write is not known.","details":null,"hint":"The write may have been applied. Read the affected rows before you send it again.","retryable":"with_care","retry_after_ms":null}"#
        );
    }
}
