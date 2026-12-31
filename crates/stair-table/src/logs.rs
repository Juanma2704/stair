// SPDX-License-Identifier: Apache-2.0
//! The change log of a table's org (PD4). The binaries implement it; this crate names no backend.

use std::sync::Arc;

use async_trait::async_trait;
use stair_log::LogAppend;

use crate::error::TableError;
use crate::model::ResolvedTable;
use crate::token::LogFormat;

#[async_trait]
pub trait ChangeLogs: Send + Sync + 'static {
    /// The change log for `table`'s org. Builds it on first use.
    async fn log_for(&self, table: &ResolvedTable) -> Result<Arc<dyn LogAppend>, TableError>;

    /// Token format tag of every stream this deployment serves.
    fn format(&self) -> LogFormat;
}

/// One log for every table, as tests give it.
#[cfg(test)]
pub(crate) struct FixedLog(pub Arc<dyn LogAppend>, pub LogFormat);

#[cfg(test)]
#[async_trait]
impl ChangeLogs for FixedLog {
    async fn log_for(&self, _: &ResolvedTable) -> Result<Arc<dyn LogAppend>, TableError> {
        Ok(Arc::clone(&self.0))
    }

    fn format(&self) -> LogFormat {
        self.1
    }
}
