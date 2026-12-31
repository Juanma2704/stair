// SPDX-License-Identifier: Apache-2.0
//! The seam between the open Table API and an edition that adds authorization (P13.7 D4, PD7).
//! The open edition is [`OpenEdition`]; the enterprise edition lives in its own crate and is handed
//! to [`crate::run_with`] by its own binary. Nothing in this crate names that crate.

use std::sync::Arc;

use axum::Router;
use stair_bridge::SecretSource;
use stair_metrics::Edition;
use stair_rt::Deployment;
use stair_table::{
    AuthMode, Authz, Bounds, KeyAuthority, OrgDatabases, TableDirectory, TableService,
};

pub use crate::auth::CredentialExtension;
use crate::{KeySecrets, RunError};

/// Routes an edition adds over the table service (PD19): members, groups, grants. They revoke a
/// removed key's secrets through [`KeySecrets`] (P13.10 D4).
pub type AccessRoutes = Box<dyn FnOnce(Arc<TableService>, KeySecrets) -> Router + Send>;

/// What boot has built that an edition may wrap or read.
pub struct EditionContext {
    pub mode: AuthMode,
    pub secrets: SecretSource,
    pub orgs: OrgDatabases,
    pub directory: Arc<dyn TableDirectory>,
    pub bounds: Bounds,
}

/// What an edition gives the process: the org databases (with its gate), the authorization, and
/// the credential layer, routes and API keys it adds, if any.
pub struct Composed {
    pub orgs: Arc<OrgDatabases>,
    pub authz: Authz,
    pub credentials: Option<Arc<dyn CredentialExtension>>,
    pub routes: Option<AccessRoutes>,
    /// With keys, the org's service-token routes make API keys (P13.10 D2).
    pub keys: Option<Arc<dyn KeyAuthority>>,
}

impl Composed {
    /// No authorization beyond `off` and `enforce` identity: no gate, no extra credentials.
    pub fn open(orgs: OrgDatabases) -> Self {
        Self {
            orgs: Arc::new(orgs),
            authz: Authz::open(),
            credentials: None,
            routes: None,
            keys: None,
        }
    }
}

/// An authorization edition of the Table API, chosen once at boot. `oss` is always open; `dev`
/// and `cloud` go through [`TableApiEdition::compose`]. Never a fallback from an edition to open.
pub trait TableApiEdition: Send + Sync + 'static {
    /// The label of `stair_build_info`.
    fn name(&self) -> Edition;
    /// Whether this edition may run under `deployment`; the open edition refuses `cloud`.
    fn serves(&self, deployment: Deployment) -> bool;
    /// The org databases, authorization, credentials and routes for a served `dev` or `cloud`.
    fn compose(&self, ctx: EditionContext) -> Result<Composed, RunError>;
}

/// The public build: no kernel.
pub struct OpenEdition;

impl TableApiEdition for OpenEdition {
    fn name(&self) -> Edition {
        Edition::Open
    }

    fn serves(&self, deployment: Deployment) -> bool {
        deployment != Deployment::Cloud
    }

    fn compose(&self, ctx: EditionContext) -> Result<Composed, RunError> {
        Ok(Composed::open(ctx.orgs))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn edition_open_serves_oss_and_dev_and_refuses_cloud() {
        let open = OpenEdition;
        assert!(open.serves(Deployment::Oss));
        assert!(open.serves(Deployment::Dev));
        assert!(!open.serves(Deployment::Cloud));
        assert_eq!(open.name(), Edition::Open);
    }
}
