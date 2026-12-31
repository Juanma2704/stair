// SPDX-License-Identifier: Apache-2.0
//! The org install hook (P13.7 D5): the one seam where an edition writes its own objects into an
//! org database. The controller owns provisioning, the seal and the rekey; the hook owns whatever
//! else an edition keeps beside them. The open build installs nothing.

use std::fmt;

use async_trait::async_trait;
use stair_bridge::provision::OrgRoles;
use stair_bridge::table_sql::Statement;
use stair_bridge::{PgSession, RetryHint, WriteError};
use stair_catalog::TableId;

const STEP_REFUSED: &str = "org database step refused";

/// What an apply tells the hook after steps 1 to 4: the org's roles and the document's tables.
pub struct OrgInstallPlan<'a> {
    /// The owner and the two login roles of the org.
    pub roles: &'a OrgRoles,
    /// The document's batch workflow outputs.
    pub outputs: &'a [[u8; 16]],
    /// Every declared document table and its dataset; no workflow output.
    pub table_datasets: Vec<([u8; 16], String)>,
    /// `user:<id>` of the creator of a new project; every other apply sets `None`.
    pub first_admin: Option<&'a str>,
    /// The org record's runtime principal when the record names an app and a non-empty runtime,
    /// whoever applies: step 5 grants it `reader` on each new output (D9, PD16). The open build
    /// ignores it.
    pub output_grant: Option<&'a str>,
}

/// Why the hook stopped an apply.
#[derive(Debug)]
pub enum InstallError {
    /// Retry on the next pass.
    Transient(WriteError),
    /// The hook found a state it refuses. `object` names it.
    Permanent {
        /// The object the hook refused.
        object: String,
        /// A fixed reason; never the database's wording.
        reason: &'static str,
    },
}

impl InstallError {
    /// A driver failure: retryable stays transient; anything else is a refusal that names
    /// `object`. The database's own wording never reaches the caller; the log keeps it.
    pub fn from_write(object: &str, err: WriteError) -> Self {
        if err.retry_hint() == RetryHint::Retryable {
            return Self::Transient(err);
        }
        tracing::warn!(
            object,
            error = err.redacted_message(),
            "org database step refused"
        );
        Self::Permanent {
            object: object.to_owned(),
            reason: STEP_REFUSED,
        }
    }

    /// A refusal of `object` with a fixed `reason`.
    pub fn refused(object: &str, reason: &'static str) -> Self {
        Self::Permanent {
            object: object.to_owned(),
            reason,
        }
    }
}

/// What an edition keeps in an org database beside the controller's own objects.
#[async_trait]
pub trait OrgInstallHook: fmt::Debug + Send + Sync + 'static {
    /// Step 5, on the org database as its owner. Idempotent: an apply runs it again.
    async fn install(
        &self,
        session: &mut PgSession,
        plan: &OrgInstallPlan<'_>,
    ) -> Result<(), InstallError>;

    /// Runs in the purge transaction of `table`, after its binding row goes.
    fn purge_table(&self, table: TableId) -> Option<Statement>;

    /// Runs in the function step's transaction after the functions are created. `forgotten` are
    /// the functions that are gone or whose definition changed; `rows` are every function's
    /// `(name, table id, write)`.
    fn function_rows(
        &self,
        forgotten: &[String],
        rows: &[(String, [u8; 16], bool)],
    ) -> Vec<Statement>;

    /// Principals holding an access row on each of `objects` of `kind`, as `(object, principal)`.
    /// Read-only. The open build answers none (PD17).
    async fn grants(
        &self,
        _session: &mut PgSession,
        _kind: &str,
        _objects: &[String],
    ) -> Result<Vec<(String, String)>, InstallError> {
        Ok(Vec::new())
    }

    /// The ids among `objects` (table ids) that a `source_writer` row names (P14.6 PD5).
    /// Read-only. The open build answers none.
    async fn source_tables(
        &self,
        _session: &mut PgSession,
        _objects: &[String],
    ) -> Result<Vec<String>, InstallError> {
        Ok(Vec::new())
    }

    /// The `service:src-` members with no `source_writer` row (P14.6 review finding 8).
    /// Read-only. The open build answers none.
    async fn orphan_source_members(
        &self,
        _session: &mut PgSession,
    ) -> Result<Vec<String>, InstallError> {
        Ok(Vec::new())
    }

    /// Step 5's sweep of expired unclaimed source writers, run as the owner; it answers the
    /// swept source ids, one per row (P14.6 E3, PD3). The open build has none.
    fn source_sweep(&self) -> Option<Statement> {
        None
    }
}

/// The open build: nothing is installed and nothing is purged.
#[derive(Debug)]
pub struct NoInstallHook;

#[async_trait]
impl OrgInstallHook for NoInstallHook {
    async fn install(&self, _: &mut PgSession, _: &OrgInstallPlan<'_>) -> Result<(), InstallError> {
        Ok(())
    }

    fn purge_table(&self, _: TableId) -> Option<Statement> {
        None
    }

    fn function_rows(&self, _: &[String], _: &[(String, [u8; 16], bool)]) -> Vec<Statement> {
        Vec::new()
    }
}
