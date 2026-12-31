// SPDX-License-Identifier: Apache-2.0
//! The gate a controller puts on each session its config opens (P13.11 D14).

use std::fmt::Debug;
use std::sync::Arc;

use async_trait::async_trait;

use crate::write::WriteError;

use super::session::PgSession;

/// Runs on every session a config opens, before the caller gets it.
#[async_trait]
pub trait LeadCheck: Debug + Send + Sync {
    /// Errs unless this process still leads. Then ends the sessions of older leaders, once.
    async fn admit(&self, session: &mut PgSession) -> Result<(), WriteError>;
    /// The first half alone, for a change outside Postgres.
    async fn leads(&self) -> Result<(), WriteError>;
}

/// The name a controller's sessions carry and the check each one passes.
#[derive(Clone, Debug)]
pub struct SessionLead {
    /// `application_name`: `stair-controller/<instance>/<epoch>`, at most 63 bytes.
    pub name: String,
    /// Run once a session is open.
    pub check: Arc<dyn LeadCheck>,
}
