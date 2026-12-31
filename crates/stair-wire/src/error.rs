// SPDX-License-Identifier: Apache-2.0
//! Error bodies, their codes and retry classes.

use serde::{Deserialize, Serialize};

/// The `retryable` field: whether a refused request may be sent again, and how.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RetryClass {
    Yes,
    YesWithCare,
    NotAsSent,
    No,
}

impl RetryClass {
    const ALL: [Self; 4] = [Self::Yes, Self::YesWithCare, Self::NotAsSent, Self::No];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Yes => "yes",
            Self::YesWithCare => "with_care",
            Self::NotAsSent => "not_as_sent",
            Self::No => "no",
        }
    }

    pub fn parse(text: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|class| class.as_str() == text)
    }
}

text_serde!(RetryClass, closed);

/// Every code the Table API and `stair-table` emit. `ErrorBody.code` stays a string, so a code
/// this enum does not know still reads (PD16).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ErrorCode {
    Backpressure,
    NotEnoughReplicas,
    OutcomeUnknown,
    Unavailable,
    TailLost,
    ReadTooLong,
    TxnConflict,
    StaleSchema,
    InvalidRecord,
    InvalidFilter,
    NotSingular,
    KeyExists,
    Conflict,
    IdempotencyKeyReused,
    CrossOwnerRefused,
    NotLakeTable,
    StaleToken,
    TokenAhead,
    VersionConflict,
    ImmutableField,
    TableRetired,
    TableReadOnly,
    NotReady,
    NotSupported,
    NotFound,
    Unauthorized,
    Unauthenticated,
    McpOff,
    FunctionNotFound,
    ReadOnlyViolation,
    FunctionMethodNotAllowed,
    InvalidPath,
    InvalidRequest,
    FileTooLarge,
    PendingUploadsFull,
    UploadNotFound,
    UploadRejected,
    UploadExpired,
    WriteConflict,
    FileNotFound,
    FileIntegrity,
    StoreRefused,
    StoreUnavailable,
    Internal,
    InvalidConfig,
    RevisionStale,
    ApplyPartial,
    ApplyBlocked,
    Timeout,
    OrgCap,
    OrgCeiling,
    PreconditionRequired,
    MethodNotAllowed,
    DeployRefused,
    SourceIdTaken,
    SourceNotInThisEdition,
    FunctionFailed,
    InstanceBound,
    InstanceOverLimit,
}

/// Starts every deploy refusal the controller returns, so the Table API can tell it from another
/// `PermissionDenied` (P19.3 PD14).
pub const DEPLOY_REFUSED_PREFIX: &str = "deploy refused: ";

/// Starts the controller's refusal of an org a single-org installation is not bound to, followed by
/// the bound org (P13.7 A4-D10).
pub const INSTANCE_BOUND_PREFIX: &str = "instance_bound: ";

/// Starts the controller's refusal of a write on an installation that holds more than one org
/// (P13.7 A4-D10).
pub const INSTANCE_OVER_LIMIT_PREFIX: &str = "instance_over_limit: ";

impl ErrorCode {
    const ALL: [Self; 59] = [
        Self::Backpressure,
        Self::NotEnoughReplicas,
        Self::OutcomeUnknown,
        Self::Unavailable,
        Self::TailLost,
        Self::ReadTooLong,
        Self::TxnConflict,
        Self::StaleSchema,
        Self::InvalidRecord,
        Self::InvalidFilter,
        Self::NotSingular,
        Self::KeyExists,
        Self::Conflict,
        Self::IdempotencyKeyReused,
        Self::CrossOwnerRefused,
        Self::NotLakeTable,
        Self::StaleToken,
        Self::TokenAhead,
        Self::VersionConflict,
        Self::ImmutableField,
        Self::TableRetired,
        Self::TableReadOnly,
        Self::NotReady,
        Self::NotSupported,
        Self::NotFound,
        Self::Unauthorized,
        Self::Unauthenticated,
        Self::McpOff,
        Self::FunctionNotFound,
        Self::ReadOnlyViolation,
        Self::FunctionMethodNotAllowed,
        Self::InvalidPath,
        Self::InvalidRequest,
        Self::FileTooLarge,
        Self::PendingUploadsFull,
        Self::UploadNotFound,
        Self::UploadRejected,
        Self::UploadExpired,
        Self::WriteConflict,
        Self::FileNotFound,
        Self::FileIntegrity,
        Self::StoreRefused,
        Self::StoreUnavailable,
        Self::Internal,
        Self::InvalidConfig,
        Self::RevisionStale,
        Self::ApplyPartial,
        Self::ApplyBlocked,
        Self::Timeout,
        Self::OrgCap,
        Self::OrgCeiling,
        Self::PreconditionRequired,
        Self::MethodNotAllowed,
        Self::DeployRefused,
        Self::SourceIdTaken,
        Self::SourceNotInThisEdition,
        Self::FunctionFailed,
        Self::InstanceBound,
        Self::InstanceOverLimit,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Backpressure => "backpressure",
            Self::NotEnoughReplicas => "not_enough_replicas",
            Self::OutcomeUnknown => "outcome_unknown",
            Self::Unavailable => "unavailable",
            Self::TailLost => "tail_lost",
            Self::ReadTooLong => "read_too_long",
            Self::TxnConflict => "txn_conflict",
            Self::StaleSchema => "stale_schema",
            Self::InvalidRecord => "invalid_record",
            Self::InvalidFilter => "invalid_filter",
            Self::NotSingular => "not_singular",
            Self::KeyExists => "key_exists",
            Self::Conflict => "conflict",
            Self::IdempotencyKeyReused => "idempotency_key_reused",
            Self::CrossOwnerRefused => "cross_owner_refused",
            Self::NotLakeTable => "not_lake_table",
            Self::StaleToken => "stale_token",
            Self::TokenAhead => "token_ahead",
            Self::VersionConflict => "version_conflict",
            Self::ImmutableField => "immutable_field",
            Self::TableRetired => "table_retired",
            Self::TableReadOnly => "table_read_only",
            Self::NotReady => "not_ready",
            Self::NotSupported => "not_supported",
            Self::NotFound => "not_found",
            Self::Unauthorized => "unauthorized",
            Self::Unauthenticated => "unauthenticated",
            Self::McpOff => "mcp_off",
            Self::FunctionNotFound => "PGRST202",
            Self::ReadOnlyViolation => "25006",
            Self::FunctionMethodNotAllowed => "PGRST101",
            Self::InvalidPath => "invalid_path",
            Self::InvalidRequest => "invalid_request",
            Self::FileTooLarge => "file_too_large",
            Self::PendingUploadsFull => "pending_uploads_full",
            Self::UploadNotFound => "upload_not_found",
            Self::UploadRejected => "upload_rejected",
            Self::UploadExpired => "upload_expired",
            Self::WriteConflict => "write_conflict",
            Self::FileNotFound => "file_not_found",
            Self::FileIntegrity => "file_integrity",
            Self::StoreRefused => "store_refused",
            Self::StoreUnavailable => "store_unavailable",
            Self::Internal => "internal",
            Self::InvalidConfig => "invalid_config",
            Self::RevisionStale => "revision_stale",
            Self::ApplyPartial => "apply_partial",
            Self::ApplyBlocked => "apply_blocked",
            Self::Timeout => "timeout",
            Self::OrgCap => "org_cap",
            Self::OrgCeiling => "org_ceiling",
            Self::PreconditionRequired => "precondition_required",
            Self::MethodNotAllowed => "method_not_allowed",
            Self::DeployRefused => "deploy_refused",
            Self::SourceIdTaken => "source_id_taken",
            Self::SourceNotInThisEdition => "source_not_in_this_edition",
            Self::FunctionFailed => "function_failed",
            Self::InstanceBound => "instance_bound",
            Self::InstanceOverLimit => "instance_over_limit",
        }
    }

    pub fn parse(code: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|known| known.as_str() == code)
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct ErrorBody {
    pub code: String,
    pub message: String,
    pub details: Option<String>,
    pub hint: String,
    pub retryable: RetryClass,
    pub retry_after_ms: Option<u64>,
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    #[test]
    fn round_trip_retry_class_writes_the_server_text() {
        for (class, text) in [
            (RetryClass::Yes, "yes"),
            (RetryClass::YesWithCare, "with_care"),
            (RetryClass::NotAsSent, "not_as_sent"),
            (RetryClass::No, "no"),
        ] {
            let json = format!("\"{text}\"");
            assert_eq!(serde_json::to_string(&class).unwrap(), json);
            assert_eq!(serde_json::from_str::<RetryClass>(&json).unwrap(), class);
        }
        assert!(serde_json::from_str::<RetryClass>("\"YesWithCare\"").is_err());
    }

    #[test]
    fn round_trip_error_code_through_as_str_and_parse() {
        let texts: HashSet<_> = ErrorCode::ALL.iter().map(|code| code.as_str()).collect();
        assert_eq!(texts.len(), ErrorCode::ALL.len(), "two codes share a text");
        for code in ErrorCode::ALL {
            assert_eq!(ErrorCode::parse(code.as_str()), Some(code));
        }
        assert_eq!(ErrorCode::parse("with_care"), None);
        assert_eq!(
            ErrorCode::parse("PGRST202"),
            Some(ErrorCode::FunctionNotFound)
        );
        assert_eq!(
            ErrorCode::parse("25006"),
            Some(ErrorCode::ReadOnlyViolation)
        );
    }

    #[test]
    fn mcp_off_code_round_trips_and_is_listed_once() {
        assert_eq!(ErrorCode::McpOff.as_str(), "mcp_off");
        assert_eq!(ErrorCode::parse("mcp_off"), Some(ErrorCode::McpOff));
        let listed = ErrorCode::ALL
            .iter()
            .filter(|code| **code == ErrorCode::McpOff)
            .count();
        assert_eq!(listed, 1);
    }

    #[test]
    fn round_trip_error_body_keeps_key_order() {
        for body in [
            r#"{"code":"backpressure","message":"m","details":null,"hint":"h","retryable":"yes","retry_after_ms":250}"#,
            r#"{"code":"invalid_filter","message":"m","details":"d","hint":"h","retryable":"no","retry_after_ms":null}"#,
        ] {
            let parsed: ErrorBody = serde_json::from_str(body).unwrap();
            assert_eq!(serde_json::to_string(&parsed).unwrap(), body);
        }
    }

    #[test]
    fn unknown_error_code_parses_to_none_and_the_body_still_reads() {
        assert_eq!(ErrorCode::parse("no_such_code"), None);
        let body = r#"{"code":"no_such_code","message":"m","details":null,"hint":"h","retryable":"with_care","retry_after_ms":null}"#;
        let parsed: ErrorBody = serde_json::from_str(body).unwrap();
        assert_eq!(parsed.code, "no_such_code");
        assert_eq!(parsed.retryable, RetryClass::YesWithCare);
    }

    #[test]
    fn function_failed_code_round_trips_and_is_listed() {
        assert_eq!(
            ErrorCode::parse("function_failed"),
            Some(ErrorCode::FunctionFailed)
        );
        assert_eq!(ErrorCode::FunctionFailed.as_str(), "function_failed");
        assert!(ErrorCode::ALL.contains(&ErrorCode::FunctionFailed));
        assert_eq!(ErrorCode::parse("P0001"), None);
        assert_eq!(ErrorCode::parse("function-failed"), None);
    }

    #[test]
    fn deploy_refused_code_and_prefix() {
        assert_eq!(
            ErrorCode::parse("deploy_refused"),
            Some(ErrorCode::DeployRefused)
        );
        assert_eq!(ErrorCode::DeployRefused.as_str(), "deploy_refused");
        assert_eq!(DEPLOY_REFUSED_PREFIX, "deploy refused: ");
        assert_eq!(ErrorCode::parse("deploy-refused"), None);
    }

    #[test]
    fn instance_bound_code_and_prefix() {
        assert_eq!(
            ErrorCode::parse("instance_bound"),
            Some(ErrorCode::InstanceBound)
        );
        assert_eq!(ErrorCode::InstanceBound.as_str(), "instance_bound");
        assert_eq!(INSTANCE_BOUND_PREFIX, "instance_bound: ");
        assert_eq!(ErrorCode::parse("instance-bound"), None);
    }

    #[test]
    fn instance_over_limit_code_and_prefix() {
        assert_eq!(
            ErrorCode::parse("instance_over_limit"),
            Some(ErrorCode::InstanceOverLimit)
        );
        assert_eq!(ErrorCode::InstanceOverLimit.as_str(), "instance_over_limit");
        assert_eq!(INSTANCE_OVER_LIMIT_PREFIX, "instance_over_limit: ");
        assert_eq!(ErrorCode::parse("instance-over-limit"), None);
    }
}
