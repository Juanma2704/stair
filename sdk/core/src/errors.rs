// SPDX-License-Identifier: Apache-2.0
//! `Failure`, `ErrorClass` and `class_of` (PD6): a server code picks the class first, then the
//! retry class, then the HTTP status. The write end states sort a stopped write's rows, Operational
//! and Lake alike (D3).

use std::ops::Range;

use stair_wire::{APPENDED, ErrorBody, ErrorCode, LakeRowOutcome, RetryClass, header};

use crate::http::{Fault, HttpReply};

/// The client-only code for a 3xx reply, or a reply outside the accepted statuses whose body is
/// not an error body (PD5).
pub(crate) const UNEXPECTED_REPLY: &str = "unexpected_reply";

/// Why a call failed: the server's error body, or the core's own refusal with no status.
#[derive(Clone, Debug, PartialEq)]
pub struct Failure {
    pub class: ErrorClass,
    pub code: String,
    pub message: String,
    pub details: Option<String>,
    pub hint: Option<String>,
    pub retryable: Option<RetryClass>,
    pub retry_after_ms: Option<u64>,
    pub status: Option<u16>,
    pub schema_revision: Option<u64>,
    pub outcome_unknown: bool,
    pub partial: Option<Partial>,
    pub cause: Option<Box<Failure>>,
}

impl Failure {
    /// A failure with no server reply behind it.
    pub(crate) fn client(class: ErrorClass, code: &str, message: &str) -> Failure {
        Failure {
            class,
            code: code.to_owned(),
            message: message.to_owned(),
            details: None,
            hint: None,
            retryable: None,
            retry_after_ms: None,
            status: None,
            schema_revision: None,
            outcome_unknown: false,
            partial: None,
            cause: None,
        }
    }

    /// The server's error body as a `Failure`, or `None` for a 3xx or a body that is not an
    /// `ErrorBody`.
    pub(crate) fn from_reply(reply: &HttpReply) -> Option<Failure> {
        if REDIRECTS.contains(&reply.status) {
            return None;
        }
        let body: ErrorBody = serde_json::from_slice(&reply.body).ok()?;
        Some(Failure {
            class: class_of(&body.code, body.retryable, reply.status),
            outcome_unknown: body.code == ErrorCode::OutcomeUnknown.as_str(),
            code: body.code,
            message: body.message,
            details: body.details,
            hint: Some(body.hint),
            retryable: Some(body.retryable),
            retry_after_ms: body.retry_after_ms,
            status: Some(reply.status),
            schema_revision: reply
                .header(header::SCHEMA_REVISION)
                .and_then(|revision| revision.parse().ok()),
            partial: None,
            cause: None,
        })
    }

    /// A 3xx, or a status the step does not accept with a body that is not an error body.
    pub(crate) fn unexpected_reply(status: u16) -> Failure {
        Failure {
            status: Some(status),
            ..Failure::client(
                ErrorClass::Other,
                UNEXPECTED_REPLY,
                "The server answered with a status this call does not accept.",
            )
        }
    }

    /// No reply after the budget. A lost reply sets `outcome_unknown`: the request may have run.
    pub(crate) fn transport(fault: Fault) -> Failure {
        match fault {
            Fault::NotSent => Failure::client(
                ErrorClass::Transport,
                ErrorCode::Unavailable.as_str(),
                "The request could not be sent.",
            ),
            Fault::Unknown => Failure {
                outcome_unknown: true,
                ..Failure::client(
                    ErrorClass::Transport,
                    ErrorCode::OutcomeUnknown.as_str(),
                    "The request got no reply; it may have run.",
                )
            },
        }
    }
}

/// How one row of the chunk that stopped a write ended (program § Write end states).
#[derive(Clone, Copy)]
pub(crate) enum RowEnd<'a> {
    /// The request's last answer is an error reply, or every attempt ended `fault(NotSent)`.
    Failed,
    /// An attempt got a lost reply or a 504 `outcome_unknown`, and none got a 2xx.
    Unknown,
    /// The row's last Lake status.
    Lake(&'a LakeRowOutcome),
}

/// The `Failure` of a write of `rows` rows that stopped at the chunk starting at `start`, one
/// entry of `ends` per chunk row; `cause` is the answer that stopped it. Rows before the chunk
/// committed, rows after it were not sent (PD7). The bare `cause` when it alone tells the truth
/// about every row: nothing committed, nothing left unsent, every row ended on that one answer,
/// and it failed or says the outcome is unknown. Else `PartialWrite` (D3).
pub(crate) fn write_failure(
    rows: usize,
    start: usize,
    ends: Vec<RowEnd>,
    cause: Failure,
    lake_rows: Vec<LakeRow>,
) -> Failure {
    let end = start + ends.len();
    let whole = start == 0 && end == rows;
    let bare = ends.iter().all(|row| matches!(row, RowEnd::Failed))
        || (cause.outcome_unknown && ends.iter().all(|row| matches!(row, RowEnd::Unknown)));
    if whole && bare {
        return cause;
    }
    let mut partial = Partial {
        committed: non_empty(0..start),
        failed: Vec::new(),
        unknown: Vec::new(),
        not_sent: non_empty(end..rows),
        lake_rows,
    };
    for (row, row_end) in (start..end).zip(ends) {
        match row_end {
            RowEnd::Failed => push_failed(&mut partial.failed, row, &cause),
            RowEnd::Unknown => push(&mut partial.unknown, row),
            RowEnd::Lake(outcome) if outcome.status == APPENDED => {
                push(&mut partial.committed, row);
            }
            RowEnd::Lake(outcome) if outcome.status == ErrorCode::OutcomeUnknown.as_str() => {
                push(&mut partial.unknown, row);
            }
            RowEnd::Lake(outcome) => {
                push_failed(&mut partial.failed, row, &lake_row_failure(outcome));
            }
        }
    }
    Failure {
        class: ErrorClass::PartialWrite,
        partial: Some(partial),
        cause: Some(Box::new(cause.clone())),
        ..cause
    }
}

/// A Lake row that was not appended, as a `Failure`: its status is the code, with its retry
/// class and hint. The row has no HTTP status of its own; the class goes by code, then retry
/// class, else `Other`.
pub(crate) fn lake_row_failure(outcome: &LakeRowOutcome) -> Failure {
    let retryable = outcome.retryable.unwrap_or(RetryClass::No);
    Failure {
        outcome_unknown: outcome.status == ErrorCode::OutcomeUnknown.as_str(),
        hint: outcome.hint.clone(),
        retryable: outcome.retryable,
        ..Failure::client(
            class_of(&outcome.status, retryable, STATUS_OK),
            &outcome.status,
            &format!("The row was not appended: {}.", outcome.status),
        )
    }
}

/// Adds `row` to the last range when it follows it, else as a new range.
fn push(ranges: &mut Vec<Range<usize>>, row: usize) {
    match ranges.last_mut() {
        Some(last) if last.end == row => last.end += 1,
        _ => ranges.push(row..row + 1),
    }
}

/// Adds `row` to the last failed range when it follows it with the same failure.
fn push_failed(failed: &mut Vec<(Range<usize>, Failure)>, row: usize, failure: &Failure) {
    match failed.last_mut() {
        Some((last, same)) if last.end == row && same == failure => last.end += 1,
        _ => failed.push((row..row + 1, failure.clone())),
    }
}

fn non_empty(range: Range<usize>) -> Vec<Range<usize>> {
    if range.is_empty() {
        Vec::new()
    } else {
        vec![range]
    }
}

/// The error class each language raises for a `Failure` (D3).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ErrorClass {
    NotFound,
    PermissionDenied,
    InvalidRequest,
    Conflict,
    Retryable,
    Transport,
    PartialWrite,
    Other,
}

/// How a chunked write ended, row range by row range (D3).
#[derive(Clone, Debug, PartialEq)]
pub struct Partial {
    pub committed: Vec<Range<usize>>,
    pub failed: Vec<(Range<usize>, Failure)>,
    pub unknown: Vec<Range<usize>>,
    pub not_sent: Vec<Range<usize>>,
    pub lake_rows: Vec<LakeRow>,
}

/// One Lake input row's last status and retry class.
#[derive(Clone, Debug, PartialEq)]
pub struct LakeRow {
    pub index: usize,
    pub status: String,
    pub retryable: Option<RetryClass>,
}

const NOT_FOUND_CODES: [ErrorCode; 4] = [
    ErrorCode::NotFound,
    ErrorCode::FunctionNotFound,
    ErrorCode::FileNotFound,
    ErrorCode::UploadNotFound,
];

const PERMISSION_DENIED_CODES: [ErrorCode; 3] = [
    ErrorCode::Unauthorized,
    ErrorCode::Unauthenticated,
    ErrorCode::McpOff,
];

const CONFLICT_CODES: [ErrorCode; 9] = [
    ErrorCode::KeyExists,
    ErrorCode::Conflict,
    ErrorCode::IdempotencyKeyReused,
    ErrorCode::TxnConflict,
    ErrorCode::StaleSchema,
    ErrorCode::VersionConflict,
    ErrorCode::StaleToken,
    ErrorCode::WriteConflict,
    ErrorCode::RevisionStale,
];

const REDIRECTS: Range<u16> = 300..400;

const STATUS_OK: u16 = 200;
const STATUS_BAD_REQUEST: u16 = 400;
const STATUS_UNAUTHORIZED: u16 = 401;
const STATUS_FORBIDDEN: u16 = 403;
const STATUS_NOT_FOUND: u16 = 404;
const STATUS_METHOD_NOT_ALLOWED: u16 = 405;
const STATUS_NOT_ACCEPTABLE: u16 = 406;
const STATUS_CONFLICT: u16 = 409;
const STATUS_PAYLOAD_TOO_LARGE: u16 = 413;
const STATUS_UNSUPPORTED_MEDIA_TYPE: u16 = 415;
const STATUS_NOT_IMPLEMENTED: u16 = 501;

/// The class of a server error: code lists, then retry class `yes` or `with_care`, then status.
pub(crate) fn class_of(code: &str, retryable: RetryClass, status: u16) -> ErrorClass {
    if let Some(known) = ErrorCode::parse(code) {
        if NOT_FOUND_CODES.contains(&known) {
            return ErrorClass::NotFound;
        }
        if PERMISSION_DENIED_CODES.contains(&known) {
            return ErrorClass::PermissionDenied;
        }
        if CONFLICT_CODES.contains(&known) {
            return ErrorClass::Conflict;
        }
    }
    if matches!(retryable, RetryClass::Yes | RetryClass::YesWithCare) {
        return ErrorClass::Retryable;
    }
    match status {
        STATUS_NOT_FOUND => ErrorClass::NotFound,
        STATUS_UNAUTHORIZED | STATUS_FORBIDDEN => ErrorClass::PermissionDenied,
        STATUS_CONFLICT => ErrorClass::Conflict,
        STATUS_BAD_REQUEST
        | STATUS_METHOD_NOT_ALLOWED
        | STATUS_NOT_ACCEPTABLE
        | STATUS_PAYLOAD_TOO_LARGE
        | STATUS_UNSUPPORTED_MEDIA_TYPE
        | STATUS_NOT_IMPLEMENTED => ErrorClass::InvalidRequest,
        _ => ErrorClass::Other,
    }
}
