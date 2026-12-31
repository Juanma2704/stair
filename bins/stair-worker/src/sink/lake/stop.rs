// SPDX-License-Identifier: Apache-2.0
//! Stops and errors of the Lake materializer (P12.37 D-IC4). `stair-sink`'s
//! Lake module is deleted in ticket 3, so the worker owns these.

use stair_bridge::Reason;
use stair_log::Partition;

use crate::task::{RetryHint, TaskError};

#[derive(Debug, thiserror::Error)]
pub(crate) enum LakeStop {
    /// Another writer moved `W` (D-IC4 third row). The task stops; the restart reclaims.
    #[error("fenced: another writer committed to {table}")]
    Fenced { table: String },
    /// Transient: catalog, S3, log or org database unavailable. The task restarts.
    #[error("retryable: {0}")]
    Retryable(String),
    /// A record or stored value no restart can fix: a decode fault, a gap, an unparsable `W`.
    #[error("permanent at {partition:?}: {cause}")]
    Permanent {
        partition: Option<Partition>,
        cause: LakeCause,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum LakeCause {
    #[error("{0:?}")]
    Fault(Reason),
    #[error("newer format")]
    NewerFormat,
    #[error("newer revision")]
    NewerRevision,
    #[error("gap")]
    Gap,
    #[error("watermark")]
    Watermark,
    #[error("shape")]
    Shape,
    /// Two keys claim one row, or a stored key no longer encodes: no restart fixes it.
    #[error("key index")]
    KeyIndex,
    /// A CDC record whose source position is not above the previous one: a second writer
    /// (P12.38 CDC-L3). No restart fixes it.
    #[error("source order")]
    SourceOrder,
}

pub(crate) fn retryable(err: impl std::fmt::Display) -> LakeStop {
    LakeStop::Retryable(err.to_string())
}

pub(crate) fn permanent(cause: LakeCause) -> LakeStop {
    LakeStop::Permanent {
        partition: None,
        cause,
    }
}

/// The message names the reason and the partition, never a payload byte.
/// `NewerRevision` stays `Retryable`: a newer layout arrives with a new spec.
pub(crate) fn lake_stop(stop: LakeStop) -> TaskError {
    let hint = match &stop {
        LakeStop::Fenced { .. } | LakeStop::Retryable(_) => RetryHint::Retryable,
        LakeStop::Permanent {
            cause: LakeCause::NewerRevision,
            ..
        } => RetryHint::Retryable,
        LakeStop::Permanent { .. } => RetryHint::Permanent,
    };
    TaskError::stop(stop.to_string(), hint)
}
