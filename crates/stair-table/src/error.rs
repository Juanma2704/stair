// SPDX-License-Identifier: Apache-2.0
use std::time::Duration;

use stair_wire::ErrorCode;
pub use stair_wire::RetryClass;
use thiserror::Error;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Feature {
    Range,
    ContentRange,
    CountExact,
    Head,
    AndGroup,
    NestedGroup,
    Negation,
    Like,
    SingleObject,
    IgnoreDuplicates,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Unsupported {
    Deferred(Feature),
    /// Recognized token or table kind the running stage does not serve.
    Excluded,
    SchemaChange,
    /// A SQL route statement that is not a `SELECT`.
    ReadOnlySql,
    /// A mixed statement names an Operational table with no Iceberg mirror (P12.43 D-ST3).
    Unmirrored {
        table: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum QueryFault {
    UnknownColumn {
        declared: Vec<String>,
    },
    Malformed {
        position: usize,
    },
    UnknownOperator,
    TypeMismatch {
        operator: &'static str,
        column_type: &'static str,
    },
    FilterRequired,
    LimitExceeded {
        limit: String,
        n: u64,
    },
    SqlSyntax,
    SqlMultipleStatements,
    SqlQualifiedName,
    /// A statement that names no table (P12.43 D-ST2).
    NoTable,
    /// A statement parameter with no value, no use or a value of the wrong type (PD7).
    BadParameter,
    /// Result filters sent to a call that has no rows to filter: a volatile call or a
    /// function that returns one value or none (P12.32 D-SF6).
    NotFilterable,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RecordFault {
    UnknownColumn {
        declared: Vec<String>,
    },
    BadType,
    BodyShape,
    BadKey,
    /// A text value or key holds U+0000, which Postgres text cannot store.
    NulText {
        column: String,
    },
    /// A `timestamp` or `timestamptz` value in neither accepted form (timestamp input D-TS5).
    BadTimestamp {
        column: String,
    },
    /// A write body whose Content-Type is not JSON (415).
    MediaType,
    /// A write body over `max_body_bytes` (413).
    TooLarge {
        limit: usize,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TailLostReason {
    Trimmed,
    Regressed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NotReadyReason {
    InPlaceChange,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeclField {
    Owner,
    WriteMode,
    Key,
    Isolation,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
    pub error: TableError,
    pub schema_revision: Option<u64>,
    pub token_decoded: bool,
}

impl Refusal {
    /// What only the kernel edition serves, refused in the open build (P14.6 PD7).
    pub fn not_in_edition(feature: &'static str) -> Refusal {
        Refusal {
            error: TableError::NotInThisEdition { feature },
            schema_revision: None,
            token_decoded: false,
        }
    }
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum TableError {
    #[error("backpressure")]
    Backpressure { retry_after: Duration },
    #[error("not enough replicas")]
    NotEnoughReplicas,
    #[error("outcome unknown")]
    OutcomeUnknown,
    #[error("unavailable")]
    Unavailable { retry_after: Duration },
    #[error("tail lost")]
    TailLost { reason: TailLostReason },
    #[error("read too long")]
    ReadTooLong,
    #[error("transaction conflict")]
    TxnConflict,
    #[error("stale schema")]
    StaleSchema { current_revision: u64 },
    #[error("invalid record")]
    InvalidRecord {
        row: Option<usize>,
        reason: RecordFault,
    },
    #[error("invalid query")]
    InvalidQuery { fault: QueryFault },
    #[error("not singular")]
    NotSingular { rows: u64 },
    #[error("key exists")]
    KeyExists,
    #[error("conflict")]
    Conflict,
    #[error("idempotency key reused")]
    IdempotencyKeyReused,
    #[error("cross-owner refused")]
    CrossOwnerRefused,
    #[error("not a lake table")]
    NotLakeTable,
    #[error("stale token")]
    StaleToken,
    #[error("token ahead")]
    TokenAhead,
    #[error("version conflict")]
    VersionConflict { current_version: u64 },
    #[error("immutable field")]
    ImmutableField { field: DeclField },
    #[error("table retired")]
    Retired,
    /// A write to a materialized view (P12.40 D-BO3) or an engine-owned table (Phase 15 PD4).
    #[error("table read only")]
    ReadOnlyTable,
    #[error("not ready")]
    NotReady { reason: NotReadyReason },
    #[error("not supported")]
    NotSupported { what: Unsupported },
    #[error("not found")]
    NotFound,
    #[error("unauthorized")]
    Unauthorized,
    /// No verified caller (P13.5 D9): one body for every cause, so a client learns nothing about why.
    #[error("unauthenticated")]
    Unauthenticated,
    /// An admin turned off the hosted MCP server for the org (P13.6 D7, D10, PD27).
    #[error("mcp off")]
    McpOff,
    /// No function of that name, or arguments that do not match its parameters (`PGRST202`).
    #[error("function not found")]
    FunctionNotFound,
    /// A function that writes ran in a read-only transaction (`25006`).
    #[error("read-only transaction")]
    ReadOnlyViolation,
    /// A source id another source, creator or spec already holds (P14.6 E3, kernel `23505`).
    #[error("source id taken")]
    SourceIdTaken,
    /// A feature only the kernel edition serves (P14.6 PD7).
    #[error("{feature} not in this edition")]
    NotInThisEdition { feature: &'static str },
    /// A single-org installation holds more than one org, so it serves no data (P13.7 A4-D9).
    #[error("instance over limit")]
    InstanceOverLimit,
    /// A function body's `stair_util.fail` rolled the call back (`P0001`). `message` is the
    /// author's text; it is not part of `Display`.
    #[error("function failed")]
    FunctionFailed { message: String },
}

/// `NotSupported` for what Stage 1 leaves out for good.
pub(crate) fn excluded() -> TableError {
    TableError::NotSupported {
        what: Unsupported::Excluded,
    }
}

/// `NotSupported` for a feature a later stage adds.
pub(crate) fn deferred(feature: Feature) -> TableError {
    TableError::NotSupported {
        what: Unsupported::Deferred(feature),
    }
}

pub(crate) fn invalid_record(row: Option<usize>, reason: RecordFault) -> TableError {
    TableError::InvalidRecord { row, reason }
}

impl TableError {
    pub fn retry(&self) -> RetryClass {
        match self {
            Self::Backpressure { .. }
            | Self::NotEnoughReplicas
            | Self::Unavailable { .. }
            | Self::ReadTooLong
            | Self::TokenAhead
            | Self::NotReady { .. } => RetryClass::Yes,
            Self::OutcomeUnknown => RetryClass::YesWithCare,
            Self::TxnConflict
            | Self::StaleSchema { .. }
            | Self::StaleToken
            | Self::VersionConflict { .. } => RetryClass::NotAsSent,
            Self::TailLost { .. }
            | Self::InvalidRecord { .. }
            | Self::InvalidQuery { .. }
            | Self::NotSingular { .. }
            | Self::KeyExists
            | Self::Conflict
            | Self::IdempotencyKeyReused
            | Self::CrossOwnerRefused
            | Self::NotLakeTable
            | Self::ImmutableField { .. }
            | Self::NotSupported { .. }
            | Self::Retired
            | Self::ReadOnlyTable
            | Self::NotFound
            | Self::Unauthorized
            | Self::Unauthenticated
            | Self::McpOff
            | Self::FunctionNotFound
            | Self::ReadOnlyViolation
            | Self::SourceIdTaken
            | Self::NotInThisEdition { .. }
            | Self::InstanceOverLimit
            | Self::FunctionFailed { .. } => RetryClass::No,
        }
    }

    pub fn code(&self) -> &'static str {
        self.wire_code().as_str()
    }

    pub fn wire_code(&self) -> ErrorCode {
        match self {
            Self::Backpressure { .. } => ErrorCode::Backpressure,
            Self::NotEnoughReplicas => ErrorCode::NotEnoughReplicas,
            Self::OutcomeUnknown => ErrorCode::OutcomeUnknown,
            Self::Unavailable { .. } => ErrorCode::Unavailable,
            Self::TailLost { .. } => ErrorCode::TailLost,
            Self::ReadTooLong => ErrorCode::ReadTooLong,
            Self::TxnConflict => ErrorCode::TxnConflict,
            Self::StaleSchema { .. } => ErrorCode::StaleSchema,
            Self::InvalidRecord { .. } => ErrorCode::InvalidRecord,
            Self::InvalidQuery { .. } => ErrorCode::InvalidFilter,
            Self::NotSingular { .. } => ErrorCode::NotSingular,
            Self::KeyExists => ErrorCode::KeyExists,
            Self::Conflict => ErrorCode::Conflict,
            Self::IdempotencyKeyReused => ErrorCode::IdempotencyKeyReused,
            Self::CrossOwnerRefused => ErrorCode::CrossOwnerRefused,
            Self::NotLakeTable => ErrorCode::NotLakeTable,
            Self::StaleToken => ErrorCode::StaleToken,
            Self::TokenAhead => ErrorCode::TokenAhead,
            Self::VersionConflict { .. } => ErrorCode::VersionConflict,
            Self::ImmutableField { .. } => ErrorCode::ImmutableField,
            Self::Retired => ErrorCode::TableRetired,
            Self::ReadOnlyTable => ErrorCode::TableReadOnly,
            Self::NotReady { .. } => ErrorCode::NotReady,
            Self::NotSupported { .. } => ErrorCode::NotSupported,
            Self::NotFound => ErrorCode::NotFound,
            Self::Unauthorized => ErrorCode::Unauthorized,
            Self::Unauthenticated => ErrorCode::Unauthenticated,
            Self::McpOff => ErrorCode::McpOff,
            Self::FunctionNotFound => ErrorCode::FunctionNotFound,
            Self::ReadOnlyViolation => ErrorCode::ReadOnlyViolation,
            Self::SourceIdTaken => ErrorCode::SourceIdTaken,
            Self::NotInThisEdition { .. } => ErrorCode::SourceNotInThisEdition,
            Self::InstanceOverLimit => ErrorCode::InstanceOverLimit,
            Self::FunctionFailed { .. } => ErrorCode::FunctionFailed,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::time::Duration;

    use super::*;

    fn record_fault() -> RecordFault {
        RecordFault::BodyShape
    }

    fn query_fault() -> QueryFault {
        QueryFault::UnknownOperator
    }

    #[test]
    fn retry_class_and_code_match_spec_7_5() {
        let cases: &[(&str, TableError, RetryClass, &str)] = &[
            (
                "Backpressure",
                TableError::Backpressure {
                    retry_after: Duration::from_secs(1),
                },
                RetryClass::Yes,
                "backpressure",
            ),
            (
                "NotEnoughReplicas",
                TableError::NotEnoughReplicas,
                RetryClass::Yes,
                "not_enough_replicas",
            ),
            (
                "OutcomeUnknown",
                TableError::OutcomeUnknown,
                RetryClass::YesWithCare,
                "outcome_unknown",
            ),
            (
                "Unavailable",
                TableError::Unavailable {
                    retry_after: Duration::from_secs(1),
                },
                RetryClass::Yes,
                "unavailable",
            ),
            (
                "TailLost",
                TableError::TailLost {
                    reason: TailLostReason::Trimmed,
                },
                RetryClass::No,
                "tail_lost",
            ),
            (
                "ReadTooLong",
                TableError::ReadTooLong,
                RetryClass::Yes,
                "read_too_long",
            ),
            (
                "TxnConflict",
                TableError::TxnConflict,
                RetryClass::NotAsSent,
                "txn_conflict",
            ),
            (
                "StaleSchema",
                TableError::StaleSchema {
                    current_revision: 3,
                },
                RetryClass::NotAsSent,
                "stale_schema",
            ),
            (
                "InvalidRecord",
                TableError::InvalidRecord {
                    row: None,
                    reason: record_fault(),
                },
                RetryClass::No,
                "invalid_record",
            ),
            (
                "InvalidQuery",
                TableError::InvalidQuery {
                    fault: query_fault(),
                },
                RetryClass::No,
                "invalid_filter",
            ),
            (
                "NotSingular",
                TableError::NotSingular { rows: 2 },
                RetryClass::No,
                "not_singular",
            ),
            (
                "KeyExists",
                TableError::KeyExists,
                RetryClass::No,
                "key_exists",
            ),
            ("Conflict", TableError::Conflict, RetryClass::No, "conflict"),
            (
                "IdempotencyKeyReused",
                TableError::IdempotencyKeyReused,
                RetryClass::No,
                "idempotency_key_reused",
            ),
            (
                "CrossOwnerRefused",
                TableError::CrossOwnerRefused,
                RetryClass::No,
                "cross_owner_refused",
            ),
            (
                "NotLakeTable",
                TableError::NotLakeTable,
                RetryClass::No,
                "not_lake_table",
            ),
            (
                "StaleToken",
                TableError::StaleToken,
                RetryClass::NotAsSent,
                "stale_token",
            ),
            (
                "TokenAhead",
                TableError::TokenAhead,
                RetryClass::Yes,
                "token_ahead",
            ),
            (
                "VersionConflict",
                TableError::VersionConflict { current_version: 1 },
                RetryClass::NotAsSent,
                "version_conflict",
            ),
            (
                "ImmutableField",
                TableError::ImmutableField {
                    field: DeclField::Owner,
                },
                RetryClass::No,
                "immutable_field",
            ),
            (
                "Retired",
                TableError::Retired,
                RetryClass::No,
                "table_retired",
            ),
            (
                "ReadOnlyTable",
                TableError::ReadOnlyTable,
                RetryClass::No,
                "table_read_only",
            ),
            (
                "NotReady",
                TableError::NotReady {
                    reason: NotReadyReason::InPlaceChange,
                },
                RetryClass::Yes,
                "not_ready",
            ),
            (
                "NotSupported",
                TableError::NotSupported {
                    what: Unsupported::SchemaChange,
                },
                RetryClass::No,
                "not_supported",
            ),
            (
                "NotFound",
                TableError::NotFound,
                RetryClass::No,
                "not_found",
            ),
            (
                "Unauthorized",
                TableError::Unauthorized,
                RetryClass::No,
                "unauthorized",
            ),
            (
                "Unauthenticated",
                TableError::Unauthenticated,
                RetryClass::No,
                "unauthenticated",
            ),
            ("McpOff", TableError::McpOff, RetryClass::No, "mcp_off"),
            (
                "SourceIdTaken",
                TableError::SourceIdTaken,
                RetryClass::No,
                "source_id_taken",
            ),
            (
                "NotInThisEdition",
                TableError::NotInThisEdition { feature: "sources" },
                RetryClass::No,
                "source_not_in_this_edition",
            ),
            (
                "InstanceOverLimit",
                TableError::InstanceOverLimit,
                RetryClass::No,
                "instance_over_limit",
            ),
        ];

        let mut codes = HashSet::new();
        for (name, err, class, code) in cases {
            assert_eq!(err.retry(), *class, "{name}");
            assert_eq!(err.code(), *code, "{name}");
            assert!(codes.insert(err.code()), "duplicate code {}", err.code());
        }
        assert_eq!(codes.len(), cases.len());
        assert_ne!(TableError::Conflict.code(), TableError::KeyExists.code());
        assert_eq!(TableError::Conflict.retry(), TableError::KeyExists.retry());
    }
}
