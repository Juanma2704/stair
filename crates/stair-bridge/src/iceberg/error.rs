// SPDX-License-Identifier: Apache-2.0
//! Iceberg errors. Classified at the origin with [`RetryHint`].

use std::error::Error as StdError;

use crate::retry::RetryHint;
use crate::secret::SecretError;

/// Classified Iceberg (or config) failure.
///
/// [`Display`] prints the identifier and the kind. It never prints a props map,
/// a `token`/`credential` value, or a presigned URL.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum IcebergError {
    /// Validation before I/O (empty uri, bad level, unqualified ref).
    #[error("invalid config: {field}")]
    Config {
        /// Field that was missing or invalid.
        field: String,
    },
    /// [`crate::secret::SecretSource::resolve`] failed.
    #[error("{0}")]
    Secret(#[from] SecretError),
    /// Table is missing. This client never creates tables.
    #[error("table {ident} does not exist — this client never creates tables")]
    TableNotFound {
        /// Dotted table identifier.
        ident: String,
    },
    /// Namespace is missing, and that is not a drop/create outcome.
    #[error("namespace {ns} not found")]
    NamespaceNotFound {
        /// Dotted namespace identifier.
        ns: String,
    },
    /// Namespace or table already exists, and that is not a create outcome.
    #[error("{what} already exists")]
    AlreadyExists {
        /// `"namespace"` or `"table"`.
        what: String,
    },
    /// Optimistic-concurrency commit failed.
    #[error("iceberg commit conflict")]
    CommitConflict,
    /// Upstream feature is unimplemented (including `update_namespace`).
    #[error("unsupported iceberg operation: {op}")]
    Unsupported {
        /// Operation that is not available.
        op: String,
    },
    /// Storage or catalog credentials went stale. Reload the table.
    #[error("expired credentials")]
    ExpiredCredentials,
    /// Everything else, with retry seeded from `Error::retryable()`.
    #[error("iceberg catalog error ({kind})")]
    Catalog {
        /// Upstream [`iceberg::ErrorKind`] name.
        kind: &'static str,
        /// Controller retry hint.
        retry_hint: RetryHint,
        /// Upstream message. Not interpolated into [`Display`].
        message: String,
        /// Preserved driver error.
        #[source]
        source: Option<Box<dyn StdError + Send + Sync + 'static>>,
    },
}

impl IcebergError {
    pub(crate) fn config(field: impl Into<String>) -> Self {
        Self::Config {
            field: field.into(),
        }
    }

    /// Controller retry hint.
    pub fn retry_hint(&self) -> RetryHint {
        match self {
            Self::CommitConflict | Self::ExpiredCredentials => RetryHint::Retryable,
            Self::Catalog { retry_hint, .. } => *retry_hint,
            Self::Config { .. }
            | Self::Secret(_)
            | Self::TableNotFound { .. }
            | Self::NamespaceNotFound { .. }
            | Self::AlreadyExists { .. }
            | Self::Unsupported { .. } => RetryHint::Permanent,
        }
    }
}

/// Port of Python `is_expired_vended_token`: message contains `ExpiredToken`,
/// `InvalidToken`, or `token has expired`.
#[cfg(any(test, feature = "iceberg"))]
pub(crate) fn message_is_expired_credentials(message: &str) -> bool {
    message.contains("ExpiredToken")
        || message.contains("InvalidToken")
        || message.contains("token has expired")
}

#[cfg(feature = "iceberg")]
fn chain_is_expired_credentials(err: &dyn StdError) -> bool {
    let mut current = Some(err);
    while let Some(e) = current {
        if message_is_expired_credentials(&e.to_string()) {
            return true;
        }
        current = e.source();
    }
    false
}

#[cfg(feature = "iceberg")]
impl From<::iceberg::Error> for IcebergError {
    fn from(err: ::iceberg::Error) -> Self {
        use ::iceberg::ErrorKind;

        if chain_is_expired_credentials(&err) {
            return Self::ExpiredCredentials;
        }

        let kind = err.kind();
        let retry_hint = if err.retryable() {
            RetryHint::Retryable
        } else {
            RetryHint::Permanent
        };
        let message = err.message().to_owned();

        match kind {
            ErrorKind::TableNotFound => Self::TableNotFound { ident: message },
            ErrorKind::NamespaceNotFound => Self::NamespaceNotFound { ns: message },
            ErrorKind::NamespaceAlreadyExists => Self::AlreadyExists {
                what: "namespace".to_owned(),
            },
            ErrorKind::TableAlreadyExists => Self::AlreadyExists {
                what: "table".to_owned(),
            },
            ErrorKind::CatalogCommitConflicts => Self::CommitConflict,
            ErrorKind::FeatureUnsupported => Self::Unsupported {
                op: if message.is_empty() {
                    "unknown".to_owned()
                } else {
                    message
                },
            },
            _ => Self::Catalog {
                kind: kind.into_static(),
                retry_hint,
                message,
                source: Some(Box::new(err)),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn set_namespace_properties_returns_unsupported() {
        let err = IcebergError::Unsupported {
            op: "update_namespace".to_owned(),
        };
        assert!(matches!(
            &err,
            IcebergError::Unsupported { op } if op == "update_namespace"
        ));
        assert_eq!(err.retry_hint(), RetryHint::Permanent);
        assert_eq!(
            err.to_string(),
            "unsupported iceberg operation: update_namespace"
        );
    }

    #[test]
    fn expired_credentials_classifier() {
        assert!(message_is_expired_credentials("ExpiredToken"));
        assert!(message_is_expired_credentials("oauth: InvalidToken"));
        assert!(message_is_expired_credentials("the token has expired"));
        assert!(!message_is_expired_credentials("table not found"));
        assert!(!message_is_expired_credentials("connection refused"));
    }

    #[test]
    fn named_variants_are_permanent_except_commit_and_expired() {
        assert_eq!(
            IcebergError::config("uri").retry_hint(),
            RetryHint::Permanent
        );
        assert_eq!(
            IcebergError::TableNotFound {
                ident: "ns.t".to_owned()
            }
            .retry_hint(),
            RetryHint::Permanent
        );
        assert_eq!(
            IcebergError::CommitConflict.retry_hint(),
            RetryHint::Retryable
        );
        assert_eq!(
            IcebergError::ExpiredCredentials.retry_hint(),
            RetryHint::Retryable
        );
    }

    #[cfg(feature = "iceberg")]
    #[test]
    fn error_kind_maps_to_variant_and_retry_hint() {
        use ::iceberg::ErrorKind;

        fn map(kind: ErrorKind, message: &str) -> IcebergError {
            IcebergError::from(::iceberg::Error::new(kind, message))
        }

        fn map_retryable(kind: ErrorKind, message: &str, retryable: bool) -> IcebergError {
            IcebergError::from(::iceberg::Error::new(kind, message).with_retryable(retryable))
        }

        let err = map(ErrorKind::TableNotFound, "ns.t");
        assert!(matches!(err, IcebergError::TableNotFound { ref ident } if ident == "ns.t"));
        assert_eq!(err.retry_hint(), RetryHint::Permanent);

        let err = map(ErrorKind::NamespaceNotFound, "ns");
        assert!(matches!(err, IcebergError::NamespaceNotFound { ref ns } if ns == "ns"));
        assert_eq!(err.retry_hint(), RetryHint::Permanent);

        let err = map(ErrorKind::NamespaceAlreadyExists, "ns");
        assert!(matches!(err, IcebergError::AlreadyExists { ref what } if what == "namespace"));
        assert_eq!(err.retry_hint(), RetryHint::Permanent);

        let err = map(ErrorKind::TableAlreadyExists, "ns.t");
        assert!(matches!(err, IcebergError::AlreadyExists { ref what } if what == "table"));
        assert_eq!(err.retry_hint(), RetryHint::Permanent);

        let err = map(ErrorKind::CatalogCommitConflicts, "conflict");
        assert!(matches!(err, IcebergError::CommitConflict));
        assert_eq!(err.retry_hint(), RetryHint::Retryable);

        let err = map(ErrorKind::FeatureUnsupported, "update_namespace");
        assert!(matches!(err, IcebergError::Unsupported { ref op } if op == "update_namespace"));
        assert_eq!(err.retry_hint(), RetryHint::Permanent);

        let err = map(ErrorKind::Unexpected, "ExpiredToken");
        assert!(matches!(err, IcebergError::ExpiredCredentials));
        assert_eq!(err.retry_hint(), RetryHint::Retryable);

        let err = map(ErrorKind::Unexpected, "InvalidToken");
        assert!(matches!(err, IcebergError::ExpiredCredentials));
        assert_eq!(err.retry_hint(), RetryHint::Retryable);

        let err = map(ErrorKind::Unexpected, "token has expired");
        assert!(matches!(err, IcebergError::ExpiredCredentials));
        assert_eq!(err.retry_hint(), RetryHint::Retryable);

        let err = map_retryable(ErrorKind::Unexpected, "boom", true);
        assert!(matches!(
            err,
            IcebergError::Catalog {
                kind: "Unexpected",
                retry_hint: RetryHint::Retryable,
                ..
            }
        ));
        assert_eq!(err.retry_hint(), RetryHint::Retryable);

        let err = map_retryable(ErrorKind::DataInvalid, "bad", false);
        assert!(matches!(
            err,
            IcebergError::Catalog {
                kind: "DataInvalid",
                retry_hint: RetryHint::Permanent,
                ..
            }
        ));
        assert_eq!(err.retry_hint(), RetryHint::Permanent);

        let err = map(ErrorKind::PreconditionFailed, "pre");
        assert!(matches!(
            err,
            IcebergError::Catalog {
                kind: "PreconditionFailed",
                retry_hint: RetryHint::Permanent,
                ..
            }
        ));
        assert_eq!(err.retry_hint(), RetryHint::Permanent);
    }
}
