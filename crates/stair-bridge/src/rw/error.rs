// SPDX-License-Identifier: Apache-2.0
//! RisingWave errors. Sqlstate → [`RetryHint`] follows
//! `impl/phases/phase-2/indexing/rw-pgwire-sqlstate.md` §Stair decision.

use std::error::Error as StdError;

use crate::retry::RetryHint;
#[cfg(any(test, feature = "client"))]
use crate::retry::{classify_sqlstate, classify_transport};
use crate::types::UnknownColumnType;

/// Classified RisingWave (or config) failure.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RwError {
    /// Probe returned a display type Stair does not create.
    #[error("unknown column type {display}")]
    UnknownColumnType {
        /// Raw `information_schema` / DDL string.
        display: String,
    },
    /// Kafka sink step with no [`super::KafkaConnect`] on the plan.
    #[error("kafka connect settings missing")]
    MissingKafkaConnect,
    /// Result set could not be interpreted.
    #[error("{reason}")]
    Decode {
        /// Why the row was unusable.
        reason: String,
    },
    /// Config failed validation before I/O.
    #[error("invalid config: {field}")]
    Config {
        /// Field that was missing or invalid.
        field: String,
    },
    /// Driver or statement failure, already classified.
    #[error("{redacted_message}")]
    Driver {
        /// Five-character SQLSTATE, or empty when the driver gave none.
        sqlstate: String,
        /// Controller retry hint. Always set.
        retry_hint: RetryHint,
        /// Fixed key from the sqlstate table; never the statement.
        redacted_message: &'static str,
        /// Preserved driver error.
        #[source]
        source: Option<Box<dyn StdError + Send + Sync + 'static>>,
    },
}

impl From<UnknownColumnType> for RwError {
    fn from(err: UnknownColumnType) -> Self {
        Self::UnknownColumnType {
            display: err.display,
        }
    }
}

impl RwError {
    pub(crate) fn decode(reason: impl Into<String>) -> Self {
        Self::Decode {
            reason: reason.into(),
        }
    }

    #[cfg(feature = "client")]
    pub(crate) fn config(field: impl Into<String>) -> Self {
        Self::Config {
            field: field.into(),
        }
    }

    #[cfg(feature = "client")]
    pub(crate) fn closed() -> Self {
        Self::Driver {
            sqlstate: String::new(),
            retry_hint: RetryHint::Retryable,
            redacted_message: "connection_closed",
            source: None,
        }
    }

    /// SQLSTATE, or empty when this is not a driver error.
    pub fn sqlstate(&self) -> &str {
        match self {
            Self::Driver { sqlstate, .. } => sqlstate,
            _ => "",
        }
    }

    /// Controller retry hint. Non-driver variants are Permanent.
    pub fn retry_hint(&self) -> RetryHint {
        match self {
            Self::Driver { retry_hint, .. } => *retry_hint,
            _ => RetryHint::Permanent,
        }
    }

    /// Stable redacted key. Never the statement, never RW's raw message.
    pub fn redacted_message(&self) -> &'static str {
        match self {
            Self::UnknownColumnType { .. } => "unknown_column_type",
            Self::MissingKafkaConnect => "missing_kafka_connect",
            Self::Decode { .. } => "config",
            Self::Config { .. } => "config",
            Self::Driver {
                redacted_message, ..
            } => redacted_message,
        }
    }
}

#[cfg(any(test, feature = "test-util"))]
impl RwError {
    /// Scripted driver failure for tests.
    pub fn test_driver(
        sqlstate: impl Into<String>,
        retry_hint: RetryHint,
        redacted_message: &'static str,
    ) -> Self {
        Self::Driver {
            sqlstate: sqlstate.into(),
            retry_hint,
            redacted_message,
            source: None,
        }
    }
}

#[cfg(feature = "client")]
impl RwError {
    /// Map `tokio_postgres::Error` from `connect` / `simple_query`.
    pub fn from_driver(err: tokio_postgres::Error) -> Self {
        if let Some(db) = err.as_db_error() {
            let sqlstate = db.code().code().to_string();
            let (retry_hint, redacted_message) = classify_sqlstate(&sqlstate);
            return Self::Driver {
                sqlstate,
                retry_hint,
                redacted_message,
                source: Some(Box::new(err)),
            };
        }
        let redacted_message = classify_transport(err.is_closed(), &err.to_string());
        Self::Driver {
            sqlstate: String::new(),
            retry_hint: RetryHint::Retryable,
            redacted_message,
            source: Some(Box::new(err)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sqlstate_table_rows() {
        let cases = [
            ("", RetryHint::Retryable, "connect"),
            ("08006", RetryHint::Permanent, "internal"),
            ("57P01", RetryHint::Retryable, "timeout"),
            ("53200", RetryHint::Retryable, "insufficient_resources"),
            ("3D000", RetryHint::Retryable, "invalid_catalog"),
            ("25P02", RetryHint::Retryable, "connection_closed"),
            ("42704", RetryHint::Permanent, "undefined_object"),
            ("42710", RetryHint::Permanent, "duplicate_object"),
            ("42601", RetryHint::Permanent, "syntax"),
            ("42P01", RetryHint::Permanent, "syntax"),
            ("23505", RetryHint::Permanent, "internal"),
            ("40001", RetryHint::Retryable, "serialization_failure"),
            ("40P01", RetryHint::Retryable, "deadlock"),
            ("55P03", RetryHint::Retryable, "lock_not_available"),
            ("XX000", RetryHint::Permanent, "syntax"),
            ("XXXXX", RetryHint::Permanent, "internal"),
        ];
        for (code, hint, key) in cases {
            let (got_hint, got_key) = classify_sqlstate(code);
            assert_eq!(got_hint, hint, "hint for {code}");
            assert_eq!(got_key, key, "key for {code}");
        }
    }

    #[test]
    fn transport_keys() {
        assert_eq!(
            classify_transport(true, "error communicating with the server"),
            "connection_closed"
        );
        assert_eq!(
            classify_transport(false, "timeout waiting for server"),
            "timeout"
        );
        assert_eq!(
            classify_transport(false, "error connecting to server"),
            "connect"
        );
    }

    #[test]
    fn non_driver_is_permanent_without_sqlstate() {
        let err = RwError::MissingKafkaConnect;
        assert_eq!(err.retry_hint(), RetryHint::Permanent);
        assert!(err.sqlstate().is_empty());
        assert_eq!(err.redacted_message(), "missing_kafka_connect");
    }
}
