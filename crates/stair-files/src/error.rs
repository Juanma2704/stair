// SPDX-License-Identifier: Apache-2.0
//! [`FileError`]: the one failure type the routes map (program § 1.1).

use std::time::Duration;

use stair_bridge::WriteError;
use stair_table::{TableError, TxnRetry};

use crate::blob::BlobError;

const DEADLOCK: &str = "40P01";
const UNIQUE_VIOLATION: &str = "23505";

#[derive(Debug, thiserror::Error)]
pub enum FileError {
    /// Directory or session failure, including `NotFound` for an unknown org or files off for
    /// the org, and the role probe under `enforce`.
    #[error(transparent)]
    Table(#[from] TableError),
    /// A D9 path rule fails; the string names the rule.
    #[error("invalid path: {0}")]
    InvalidPath(&'static str),
    #[error("invalid request: {0}")]
    InvalidRequest(&'static str),
    #[error("file too large")]
    TooLarge { max: u64 },
    #[error("too many pending uploads")]
    PendingCap { cap: u32 },
    #[error("upload not found")]
    UploadNotFound,
    #[error("upload rejected")]
    UploadRejected,
    #[error("upload expired")]
    UploadExpired,
    #[error("write conflict")]
    WriteConflict,
    #[error("file not found")]
    FileNotFound,
    /// A stored key or a stored size disagrees with the object. Never carries the stored key.
    #[error("file integrity")]
    Integrity,
    #[error("store unavailable")]
    StoreUnavailable { retry_after: Duration },
    #[error("store refused")]
    StoreRefused,
    /// Any other driver fault inside a transaction. The SQLSTATE is logged, never returned.
    #[error("database fault")]
    Db(#[from] WriteError),
}

impl FileError {
    /// `40P01` inside a transaction body.
    pub fn is_deadlock(&self) -> bool {
        matches!(self, Self::Db(error) if error.sqlstate() == DEADLOCK)
    }

    /// `23505`: the one-current-row index or a primary key lost a race.
    pub fn is_unique_violation(&self) -> bool {
        matches!(self, Self::Db(error) if error.sqlstate() == UNIQUE_VIOLATION)
    }

    /// Maps a store fault. A refusal is logged here and never returned.
    pub(crate) fn from_blob(error: BlobError, retry_after: Duration) -> Self {
        match error {
            BlobError::Unavailable(reason) => {
                tracing::warn!(reason, "file store unavailable");
                Self::StoreUnavailable { retry_after }
            }
            BlobError::Refused(reason) => {
                tracing::error!(reason, "file store refused");
                Self::StoreRefused
            }
        }
    }
}

impl TxnRetry for FileError {
    fn is_deadlock(&self) -> bool {
        FileError::is_deadlock(self)
    }
}
