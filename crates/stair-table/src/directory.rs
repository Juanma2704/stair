// SPDX-License-Identifier: Apache-2.0
//! `TableDirectory`: the Table API's two reads of the controller (program § 2.6, PD4).

use async_trait::async_trait;

use crate::error::TableError;
use crate::model::{OrgId, ResolvedTable, TableKind, TableName};
use crate::query::Page;

/// Name, kind, revision and key width only (PD-RD11, D-CT31). The width is what the
/// `no_key` warning reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableSummary {
    pub name: TableName,
    pub kind: TableKind,
    pub schema_revision: u64,
    pub table_id: [u8; 16],
    pub key_columns: usize,
}

/// Two reads and no method that changes a table (D-CT37).
#[async_trait]
pub trait TableDirectory: Send + Sync + 'static {
    /// `NotFound` for an unknown name; `Unavailable` when the controller is
    /// unreachable and no usable cache entry exists.
    async fn resolve(&self, org: &OrgId, name: &TableName) -> Result<ResolvedTable, TableError>;

    /// Ordered by label. Goes to the controller on every call, with no cache.
    async fn list(&self, org: &OrgId, page: Page) -> Result<Vec<TableSummary>, TableError>;

    /// Revalidates a held entry against the controller (pass 8). The default
    /// resolves again; a cached directory overrides it to bypass its cache.
    async fn confirm(&self, held: &ResolvedTable) -> Result<ResolvedTable, TableError> {
        self.resolve(&held.org, &held.name).await
    }
}
