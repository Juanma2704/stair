// SPDX-License-Identifier: Apache-2.0

/// What one event measures (architecture D1). A new unit is a new variant, never a free string.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Unit {
    StorageOperationalBytes,
    StorageLakeBytes,
    StorageFilesBytes,
    Requests,
    WorkflowSeconds,
}

impl Unit {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::StorageOperationalBytes => "storage_operational_bytes",
            Self::StorageLakeBytes => "storage_lake_bytes",
            Self::StorageFilesBytes => "storage_files_bytes",
            Self::Requests => "requests",
            Self::WorkflowSeconds => "workflow_seconds",
        }
    }

    /// The largest value one event may carry.
    #[must_use]
    pub const fn ceiling(self) -> u64 {
        match self {
            Self::StorageOperationalBytes | Self::StorageLakeBytes | Self::StorageFilesBytes => {
                1_000_000_000_000_000
            }
            Self::Requests => 1_000_000_000,
            Self::WorkflowSeconds => 86_400,
        }
    }
}
