// SPDX-License-Identifier: Apache-2.0
use crate::{BackendError, StoreError};

/// Every failure a table read can report. Closed: no authority type leaks out.
#[derive(Debug, thiserror::Error)]
pub enum TableReadError {
    /// This process lost catalog ownership (P7.16a D2). Stop reading.
    #[error("catalog ownership lost")]
    Fenced,
    /// Backend failure. A read has no side effect, so the caller may retry.
    #[error(transparent)]
    Unknown(BackendError),
    /// A stored row does not decode, or rows break an AUTH invariant. A defect.
    #[error("failed to decode {0}")]
    Decode(&'static str),
}

/// The only mapping from authority errors into table reads.
impl From<StoreError> for TableReadError {
    fn from(error: StoreError) -> Self {
        match error {
            StoreError::Fenced => Self::Fenced,
            StoreError::Unknown(backend) => Self::Unknown(backend),
            StoreError::Defect(label) => Self::Decode(label),
            // A table read names no attempt, so this cannot occur.
            StoreError::NoSuchAttempt
            | StoreError::NoSuchChange
            | StoreError::NotPublishable
            | StoreError::OwnerUnsupported => Self::Decode("unexpected authority error"),
        }
    }
}
