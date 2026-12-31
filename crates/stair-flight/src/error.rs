// SPDX-License-Identifier: Apache-2.0
use std::error::Error as StdError;

use arrow_flight::error::FlightError;
use stair_batch::{QueryError, QueryErrorKind};
use tonic::{Code, Status};

use crate::authz::AuthzError;

const MAX_MESSAGE_BYTES: usize = 2_000;
const TRUNCATED: &str = " [truncated]";

/// Crate-private RPC surface. One renderer turns this into [`Status`].
#[derive(Debug, thiserror::Error)]
pub(crate) enum RpcError {
    #[error(transparent)]
    Query(#[from] QueryError),
    #[error("missing metadata header stair-org")]
    MissingOrgHeader,
    #[error("metadata header stair-org must appear exactly once")]
    RepeatedOrgHeader,
    #[error("metadata header stair-org must not be empty")]
    EmptyOrgHeader,
    #[error("metadata header stair-org must be ASCII")]
    NonAsciiOrgHeader,
    #[error("malformed ticket")]
    MalformedTicket,
    #[error("flight descriptor type is not CMD")]
    NonCmdDescriptor,
    #[error("command is not CommandStatementQuery")]
    UnsupportedCommand,
    #[error("rpc not implemented")]
    StubbedRpc,
    #[error(transparent)]
    Authz(#[from] AuthzError),
    #[error("flight encoder fault")]
    EncoderFault,
    #[error("malformed grpc-timeout")]
    MalformedTimeout,
    #[error("grpc-timeout elapsed")]
    TimeoutElapsed,
}

impl RpcError {
    fn kind(&self) -> Option<QueryErrorKind> {
        match self {
            Self::Query(err) => Some(err.kind()),
            Self::MissingOrgHeader
            | Self::RepeatedOrgHeader
            | Self::EmptyOrgHeader
            | Self::NonAsciiOrgHeader
            | Self::MalformedTicket
            | Self::NonCmdDescriptor
            | Self::UnsupportedCommand
            | Self::StubbedRpc
            | Self::Authz(_)
            | Self::EncoderFault
            | Self::MalformedTimeout
            | Self::TimeoutElapsed => None,
        }
    }

    fn code(&self) -> Code {
        match self {
            Self::Query(err) => match err.kind() {
                QueryErrorKind::NotFound => Code::NotFound,
                QueryErrorKind::InvalidArgument => Code::InvalidArgument,
                QueryErrorKind::ResourceExhausted => Code::ResourceExhausted,
                QueryErrorKind::Unavailable => Code::Unavailable,
                QueryErrorKind::Internal => Code::Internal,
            },
            Self::MissingOrgHeader
            | Self::RepeatedOrgHeader
            | Self::EmptyOrgHeader
            | Self::NonAsciiOrgHeader
            | Self::MalformedTicket
            | Self::MalformedTimeout => Code::InvalidArgument,
            Self::NonCmdDescriptor | Self::UnsupportedCommand | Self::StubbedRpc => {
                Code::Unimplemented
            }
            Self::Authz(AuthzError::Unauthenticated) => Code::Unauthenticated,
            Self::Authz(AuthzError::PermissionDenied) => Code::PermissionDenied,
            Self::Authz(AuthzError::Unavailable { .. }) => Code::Unavailable,
            Self::EncoderFault => Code::Internal,
            Self::TimeoutElapsed => Code::ResourceExhausted,
        }
    }

    /// Render to [`Status`]: code table, source-chain message, log split.
    pub(crate) fn into_status(self, rpc: &'static str, org: Option<&str>) -> Status {
        let kind = self.kind();
        let code = self.code();
        let message = truncate_message(&source_chain(&self));
        log_failure(rpc, code, kind, org);
        Status::new(code, message)
    }
}

/// Mid-stream adapter. Same renderer as the RPC bodies; keeps the classified code.
pub(crate) fn flight_error(err: QueryError) -> FlightError {
    RpcError::Query(err).into_status("do_get", None).into()
}

fn source_chain(err: &dyn StdError) -> String {
    let mut parts = Vec::new();
    let mut current = Some(err);
    while let Some(e) = current {
        let text = e.to_string();
        if parts.last() != Some(&text) {
            parts.push(text);
        }
        current = e.source();
    }
    parts.join(" : ")
}

fn truncate_message(msg: &str) -> String {
    if msg.len() <= MAX_MESSAGE_BYTES {
        return msg.to_owned();
    }
    let mut end = MAX_MESSAGE_BYTES;
    while end > 0 && !msg.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}{TRUNCATED}", &msg[..end])
}

fn log_failure(rpc: &'static str, code: Code, kind: Option<QueryErrorKind>, org: Option<&str>) {
    let warn = match code {
        Code::NotFound
        | Code::InvalidArgument
        | Code::FailedPrecondition
        | Code::Unimplemented
        | Code::Unauthenticated
        | Code::PermissionDenied => false,
        Code::Internal | Code::Unavailable | Code::ResourceExhausted => true,
        Code::Ok
        | Code::Cancelled
        | Code::Unknown
        | Code::DeadlineExceeded
        | Code::AlreadyExists
        | Code::Aborted
        | Code::OutOfRange
        | Code::DataLoss => unreachable!("rpc renderer does not emit {code:?}"),
    };
    match (warn, kind, org) {
        (false, Some(kind), Some(org)) => {
            tracing::info!(rpc, ?code, ?kind, org, "flight rpc failed");
        }
        (false, Some(kind), None) => {
            tracing::info!(rpc, ?code, ?kind, "flight rpc failed");
        }
        (false, None, Some(org)) => {
            tracing::info!(rpc, ?code, org, "flight rpc failed");
        }
        (false, None, None) => {
            tracing::info!(rpc, ?code, "flight rpc failed");
        }
        (true, Some(kind), Some(org)) => {
            tracing::warn!(rpc, ?code, ?kind, org, "flight rpc failed");
        }
        (true, Some(kind), None) => {
            tracing::warn!(rpc, ?code, ?kind, "flight rpc failed");
        }
        (true, None, Some(org)) => {
            tracing::warn!(rpc, ?code, org, "flight rpc failed");
        }
        (true, None, None) => {
            tracing::warn!(rpc, ?code, "flight rpc failed");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::error::DataFusionError;
    use stair_batch::{ErrorClass, QueryErrorKind, ScanError};

    fn tonic_code(fe: FlightError) -> Code {
        match fe {
            FlightError::Tonic(status) => status.code(),
            other => panic!("expected FlightError::Tonic, got {other:?}"),
        }
    }

    #[test]
    fn f11_authz_error_maps_to_named_code() {
        let cases = [
            (AuthzError::Unauthenticated, Code::Unauthenticated),
            (AuthzError::PermissionDenied, Code::PermissionDenied),
            (
                AuthzError::Unavailable {
                    detail: "down".into(),
                },
                Code::Unavailable,
            ),
        ];
        for (err, expected) in cases {
            let status = RpcError::Authz(err).into_status("get_flight_info", Some("acme"));
            assert_eq!(status.code(), expected);
        }
    }

    #[test]
    fn f12_long_message_truncated_at_char_boundary() {
        let prefix = "a".repeat(1_999);
        let detail = format!("{prefix}é{}", "b".repeat(100));
        assert!(detail.len() > MAX_MESSAGE_BYTES);
        assert!(!detail.is_char_boundary(MAX_MESSAGE_BYTES));

        let status = RpcError::Query(QueryError::Internal { detail }).into_status("do_get", None);
        let msg = status.message();
        assert!(msg.ends_with(TRUNCATED), "{msg}");
        let body = &msg[..msg.len() - TRUNCATED.len()];
        assert!(body.len() <= MAX_MESSAGE_BYTES);
        assert!(body.is_char_boundary(body.len()));
        assert!(!msg.contains('é'), "must not split the multi-byte char");
        assert!(!msg.contains('b'));
    }

    #[test]
    fn f13_each_query_error_kind_maps_to_code_and_flight_error() {
        let cases = [
            (QueryErrorKind::NotFound, Code::NotFound),
            (QueryErrorKind::InvalidArgument, Code::InvalidArgument),
            (QueryErrorKind::ResourceExhausted, Code::ResourceExhausted),
            (QueryErrorKind::Unavailable, Code::Unavailable),
            (QueryErrorKind::Internal, Code::Internal),
        ];
        for (kind, expected) in cases {
            let err = hand_built(kind);
            assert_eq!(err.kind(), kind);
            let status = RpcError::from(err).into_status("do_get", Some("acme"));
            assert_eq!(status.code(), expected, "status for {kind:?}");
            assert_eq!(
                tonic_code(flight_error(hand_built(kind))),
                expected,
                "flight_error for {kind:?}"
            );
        }
    }

    fn hand_built(kind: QueryErrorKind) -> QueryError {
        match kind {
            QueryErrorKind::NotFound => QueryError::UnknownOrg {
                org: "missing".into(),
            },
            QueryErrorKind::InvalidArgument => {
                QueryError::Plan(DataFusionError::Plan("nope".into()))
            }
            QueryErrorKind::ResourceExhausted => QueryError::Scan(ScanError::ExtractTooLarge {
                table: "t".into(),
                max_rows: 1,
            }),
            QueryErrorKind::Unavailable => QueryError::Scan(ScanError::Bridge {
                class: ErrorClass::Transient,
                detail: "connect".into(),
            }),
            QueryErrorKind::Internal => QueryError::Internal {
                detail: "bug".into(),
            },
        }
    }
}
