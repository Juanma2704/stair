// SPDX-License-Identifier: Apache-2.0
//! How the relay stops (P12.38 program § 1.3). Slot facts and relation mismatches are data the
//! controller answers; only `Retryable` restarts the task with the same binding.

use stair_bridge::cdc::{CdcError, RelationMsg};
use stair_codec::TableId;

use crate::task::{RetryHint, TaskError};

/// One variant per D-CDC5 row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RebuildReason {
    SlotLost,
    IdentityChanged,
    CopyFailed,
    Truncate,
    /// Written by the controller when it classifies a mismatch; the relay never stops with it.
    #[allow(dead_code)]
    OutOfBandDdl,
    TransactionTooLarge,
}

impl RebuildReason {
    /// The text the controller reads from `cdc_request.reason`.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::SlotLost => "SlotLost",
            Self::IdentityChanged => "IdentityChanged",
            Self::CopyFailed => "CopyFailed",
            Self::Truncate => "Truncate",
            Self::OutOfBandDdl => "OutOfBandDdl",
            Self::TransactionTooLarge => "TransactionTooLarge",
        }
    }
}

/// `cdc_request.reason` for a relation the binding does not match (PD7).
pub(crate) const MISMATCH_REASON: &str = "Mismatch";

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum CdcStop {
    /// Transient: restart the task.
    Retryable(String),
    /// A request row is written first; the controller mints new generations.
    Rebuild {
        reason: RebuildReason,
        /// Empty means every table of the org.
        tables: Vec<TableId>,
    },
    /// The controller classifies it: re-place with a matching revision, or rebuild (PD7).
    Mismatch {
        table: TableId,
        relation: RelationMsg,
    },
    /// Permanent: alarm, no rebuild. The message names no payload byte.
    Fault(String),
}

impl From<CdcError> for CdcStop {
    /// A stale epoch is a stale binding, so it retries (program § 4.1 step 4).
    fn from(err: CdcError) -> Self {
        match err {
            CdcError::Transient | CdcError::Permanent("stale epoch") => {
                Self::Retryable(err.to_string())
            }
            CdcError::Permanent(reason) => Self::Fault(reason.to_owned()),
        }
    }
}

impl CdcStop {
    pub(crate) fn fault(message: impl Into<String>) -> Self {
        Self::Fault(message.into())
    }

    /// `Rebuild` and `Mismatch` stay down until the controller re-places the task, so a restart
    /// does not write the same request again.
    pub(crate) fn into_task_error(self) -> TaskError {
        match self {
            Self::Retryable(message) => TaskError::stop(message, RetryHint::Retryable),
            Self::Rebuild { reason, .. } => TaskError::stop(
                format!("cdc rebuild: {}", reason.as_str()),
                RetryHint::Permanent,
            ),
            Self::Mismatch { .. } => TaskError::stop("cdc relation mismatch", RetryHint::Permanent),
            Self::Fault(message) => {
                TaskError::stop(format!("cdc fault: {message}"), RetryHint::Permanent)
            }
        }
    }
}
