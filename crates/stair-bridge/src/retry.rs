// SPDX-License-Identifier: Apache-2.0
//! Retry classification shared by every system module's error type.

/// Whether the controller should retry this failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RetryHint {
    /// Transport / admission — new assignment with backoff.
    Retryable,
    /// Rendered SQL / catalog / config / codec — mark the pipeline Failed.
    Permanent,
}

/// Classify a five-character SQLSTATE (or empty).
///
/// Table: `impl/phases/phase-2/indexing/rw-pgwire-sqlstate.md` §Stair decision.
#[cfg(any(test, feature = "client", feature = "postgres"))]
pub(crate) fn classify_sqlstate(code: &str) -> (RetryHint, &'static str) {
    if code.is_empty() {
        return (RetryHint::Retryable, "connect");
    }
    if code.starts_with("57") {
        return (RetryHint::Retryable, "timeout");
    }
    if code.starts_with("53") {
        return (RetryHint::Retryable, "insufficient_resources");
    }
    match code {
        "3D000" => (RetryHint::Retryable, "invalid_catalog"),
        "25P02" => (RetryHint::Retryable, "connection_closed"),
        "42704" => (RetryHint::Permanent, "undefined_object"),
        "42710" => (RetryHint::Permanent, "duplicate_object"),
        "40001" => (RetryHint::Retryable, "serialization_failure"),
        "40P01" => (RetryHint::Retryable, "deadlock"),
        "55P03" => (RetryHint::Retryable, "lock_not_available"),
        // XX000 is both rendered-SQL (`syntax`) and throttle/dump (`internal`);
        // the note forbids splitting on DbError::message. Spec §9 frames XX000
        // as how rendered-SQL bugs arrive → `syntax`.
        "XX000" => (RetryHint::Permanent, "syntax"),
        c if c.starts_with("42") => (RetryHint::Permanent, "syntax"),
        _ => (RetryHint::Permanent, "internal"),
    }
}

/// Classify a driver error that carried no `DbError`.
#[cfg(any(test, feature = "client", feature = "postgres"))]
pub(crate) fn classify_transport(is_closed: bool, display: &str) -> &'static str {
    if is_closed {
        "connection_closed"
    } else if display.contains("timeout") {
        "timeout"
    } else {
        "connect"
    }
}
