// SPDX-License-Identifier: Apache-2.0
use thiserror::Error;

/// Why a log definitely did not store a record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RefusedReason {
    NotDurable,
    RecordTooLarge,
    InvalidRecord,
}

/// Outcome of one record in an append batch. Carries no record bytes.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum AppendError {
    #[error("record refused: {0:?}")]
    Refused(RefusedReason),
    #[error("log unavailable, record not sent")]
    Unavailable,
    #[error("append outcome unknown, record may be stored")]
    OutcomeUnknown,
}

/// Read, progress and trim failures. Carries no record bytes.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum LogError {
    #[error("history before the start was lost")]
    TailLost,
    #[error("position is past the end of the log")]
    PositionAhead,
    #[error("history after the position was truncated and refilled")]
    Truncated,
    #[error("position belongs to another stream instance")]
    ForeignPosition,
    #[error("position bytes are malformed or a part is too long")]
    InvalidPosition,
    #[error("unknown stream")]
    UnknownStream,
    #[error("unknown partition")]
    UnknownPartition,
    /// A chained log produced a record whose position is not the previous `next`.
    #[error("record position does not follow the previous boundary")]
    Gap,
    /// Permanent; never skipped. Names the lost entry, never its payload.
    #[error("log object lost at seq {first_seq} key {key}")]
    ObjectLost { first_seq: u64, key: String },
    /// Transient. The message is a redacted broker message, never payload.
    #[error("log unavailable: {0}")]
    Unavailable(String),
}

impl LogError {
    /// True only for `Unavailable(_)`. No `_` arm: a new variant must choose.
    pub fn is_transient(&self) -> bool {
        match self {
            LogError::Unavailable(_) => true,
            LogError::TailLost
            | LogError::PositionAhead
            | LogError::Truncated
            | LogError::ForeignPosition
            | LogError::InvalidPosition
            | LogError::UnknownStream
            | LogError::UnknownPartition
            | LogError::Gap
            | LogError::ObjectLost { .. } => false,
        }
    }
}

/// Provisioning failures. Carries no payload.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum ProvisionError {
    /// The stream cannot meet the declared durable profile.
    #[error("stream cannot meet the durable profile")]
    NotDurable,
    /// The log refused the name or the request.
    #[error("log refused the request: {0}")]
    Refused(String),
    /// The log is unreachable.
    #[error("log unavailable: {0}")]
    Unavailable(String),
}

impl ProvisionError {
    /// True only for `Unavailable(_)`. No `_` arm: a new variant must choose.
    pub fn is_transient(&self) -> bool {
        match self {
            ProvisionError::Unavailable(_) => true,
            ProvisionError::NotDurable | ProvisionError::Refused(_) => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_unavailable_is_transient() {
        assert!(LogError::Unavailable("x".into()).is_transient());
        for permanent in [
            LogError::TailLost,
            LogError::PositionAhead,
            LogError::Truncated,
            LogError::ForeignPosition,
            LogError::InvalidPosition,
            LogError::UnknownStream,
            LogError::UnknownPartition,
            LogError::Gap,
            LogError::ObjectLost {
                first_seq: 1,
                key: "k".into(),
            },
        ] {
            assert!(!permanent.is_transient(), "{permanent:?}");
        }
        assert!(ProvisionError::Unavailable("x".into()).is_transient());
        assert!(!ProvisionError::NotDurable.is_transient());
        assert!(!ProvisionError::Refused("x".into()).is_transient());
    }
}
