// SPDX-License-Identifier: Apache-2.0
//! What a server program needs to add task factories to the Pg log (P13.7 PD8): the worker's
//! wiring and the internals an added task shares with the built-in ones.

use std::sync::Arc;

use stair_bridge::{EgressPolicy, SecretSource};
use stair_control::CredentialClient;

pub use crate::config::env_optional;
pub use crate::run_log::{LoginRegistry, SinkLog, WorkerRunLog};
pub use crate::sink::lake::maintain::KEEP_SNAPSHOTS;
pub use crate::sink::lake::shape::field_name;
pub use crate::sink::lake::watermark::{BatchRange, Watermark, WatermarkError};
pub use crate::sink::lake::{OpenError, SharedLogs, catalog_config, index_of};
pub use crate::sink::{
    OrgRole, OrgRoleError, resolve_named, resolve_org_named, resolve_org_role, secret_name,
};

use crate::sink::lake::OrgDbEndpoint;
use crate::task::TaskFactory;

/// What a task on the Pg log is built from.
pub struct PgWiring<R> {
    /// The deployment's secrets.
    pub secrets: SecretSource,
    /// Fetches role passwords from the controller.
    pub credentials: CredentialClient,
    /// Where the org databases are.
    pub endpoint: OrgDbEndpoint,
    /// The process's org logs.
    pub logs: Arc<SharedLogs<R>>,
    /// Checked before every customer-database connection.
    pub policy: Arc<EgressPolicy>,
    /// Where runs are recorded; `None` records nothing.
    pub run_log: Option<WorkerRunLog>,
}

/// Task factories by task kind, registered next to the built-in ones.
pub type ExtraTasks = Vec<(&'static str, Box<dyn TaskFactory>)>;

/// Fakes and drivers for the tests of added tasks.
#[cfg(any(test, feature = "test-util"))]
pub mod testing {
    pub use crate::run_log::testing::{Kept, idle_client, idle_registry};
    pub use crate::sink::lake::parquet::CommitPolicy;
    pub use crate::sink::lake::pump;
}
