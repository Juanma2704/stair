// SPDX-License-Identifier: Apache-2.0
//! [`WriteError`] construction. Reuses the crate-private sqlstate classifier.

use crate::retry::{RetryHint, classify_sqlstate, classify_transport};
use crate::write::WriteError;

impl WriteError {
    /// Postgres gave up a wait for a lock (`55P03`): `lock_timeout` passed.
    #[must_use]
    pub fn is_lock_not_available(&self) -> bool {
        self.sqlstate() == "55P03"
    }

    /// A transaction did not get a table's lock: the wait ran out (`55P03`), or Postgres ended
    /// a deadlock by failing it (`40P01`). The whole transaction can be tried again.
    #[must_use]
    pub fn is_lock_busy(&self) -> bool {
        self.is_lock_not_available() || self.sqlstate() == "40P01"
    }
}

pub(super) fn from_driver(err: tokio_postgres::Error) -> WriteError {
    if let Some(db) = err.as_db_error() {
        let sqlstate = db.code().code().to_string();
        let (retry_hint, redacted_message) = classify_sqlstate(&sqlstate);
        return WriteError::classified(sqlstate, retry_hint, redacted_message, Some(Box::new(err)));
    }
    let redacted_message = classify_transport(err.is_closed(), &err.to_string());
    WriteError::classified(
        String::new(),
        RetryHint::Retryable,
        redacted_message,
        Some(Box::new(err)),
    )
}

pub(super) fn config() -> WriteError {
    WriteError::classified(String::new(), RetryHint::Permanent, "config", None)
}

/// An org destination the egress policy refused (P13.7 ticket 12c). The key is fixed; the
/// source names the host and the rule. A failed lookup is retried, every other rule is final.
pub(super) fn refused_by_policy(refusal: crate::egress_policy::EgressRefusal) -> WriteError {
    let hint = if refusal.is_retryable() {
        RetryHint::Retryable
    } else {
        RetryHint::Permanent
    };
    WriteError::classified(
        String::new(),
        hint,
        "egress_policy",
        Some(Box::new(refusal)),
    )
}

pub(super) fn closed() -> WriteError {
    WriteError::classified(
        String::new(),
        RetryHint::Retryable,
        "connection_closed",
        None,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_dberror_is_empty_sqlstate_retryable() {
        let err = WriteError::classified(String::new(), RetryHint::Retryable, "connect", None);
        assert!(err.sqlstate().is_empty());
        assert_eq!(err.retry_hint(), RetryHint::Retryable);
        assert_eq!(err.redacted_message(), "connect");
        let display = err.to_string();
        assert!(!display.contains("INSERT"));
        assert!(!display.contains("VALUES"));
    }

    #[test]
    fn a_lock_timeout_and_a_deadlock_are_busy_and_nothing_else_is() {
        for (sqlstate, busy) in [
            ("55P03", true),
            ("40P01", true),
            ("40001", false),
            ("57014", false),
            ("", false),
        ] {
            let (hint, key) = classify_sqlstate(sqlstate);
            let err = WriteError::classified(sqlstate, hint, key, None);
            assert_eq!(err.is_lock_busy(), busy, "{sqlstate}");
        }
    }

    #[test]
    fn shared_sqlstate_table() {
        let (hint, key) = classify_sqlstate("42P10");
        assert_eq!(hint, RetryHint::Permanent);
        assert_eq!(key, "syntax");
        let err = WriteError::classified("42P10", hint, key, None);
        assert_eq!(err.sqlstate(), "42P10");
        assert_eq!(err.retry_hint(), RetryHint::Permanent);
        assert!(!err.to_string().contains("ON CONFLICT"));
    }
}
