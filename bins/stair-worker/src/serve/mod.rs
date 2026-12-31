// SPDX-License-Identifier: Apache-2.0
//! Query serving (P5.3). Config, directory catalog, token auth, per-label Lake schema.

pub(crate) mod authz;
pub(crate) mod catalog;
pub(crate) mod config;
#[cfg(test)]
mod read_tests;

use std::net::SocketAddr;
use std::sync::Arc;

use stair_batch::{AdHocEngine, BatchRuntime, QueryEngine};
use stair_bridge::SecretSource;
use stair_control::CredentialClient;
use stair_flight::{Authorizer, StairFlightService};
use stair_rt::{CancellationToken, ServiceTask};
use tokio::net::TcpListener;
use tonic::transport::server::TcpIncoming;
use tonic::transport::{Channel, Server};

use self::authz::TokenAuthorizer;
use self::catalog::DirectoryCatalog;
use crate::membership::controller;

pub use config::QueryConfig;

const QUERY_FLIGHT_TASK: &str = "query-flight";

/// Production query mount: listen address plus the engine and authorizer
/// `run` hands to [`spawn`].
pub struct QueryMount {
    /// Bind address for the Flight SQL listener.
    pub listen: SocketAddr,
    /// Engine the Flight service calls.
    pub engine: Arc<dyn QueryEngine>,
    /// Authorizer the Flight service calls. Production is a token authorizer.
    pub authorizer: Arc<dyn Authorizer>,
}

impl QueryMount {
    /// Build the serving pool, directory catalog, ad-hoc engine, and token
    /// authorizer from boot config. The controller on `channel` answers `GetStairTable` for
    /// every table label; `credentials` carries the bootstrap token and the token hashes the
    /// authorizer checks.
    #[must_use]
    pub fn from_config(
        config: &QueryConfig,
        channel: Channel,
        credentials: &CredentialClient,
        secrets: &SecretSource,
    ) -> Self {
        let controller = controller(channel, credentials);
        let runtime = Arc::new(BatchRuntime::new(config.mem_bytes));
        let catalog = DirectoryCatalog::new(controller.clone(), secrets.clone());
        let engine = Arc::new(
            AdHocEngine::new(runtime, catalog, config.concurrency).with_timeout(config.timeout),
        );
        let authorizer = Arc::new(TokenAuthorizer::new(
            credentials.clone(),
            Arc::new(controller),
        ));
        Self {
            listen: config.listen,
            engine,
            authorizer,
        }
    }
}

/// Serve Flight SQL on an already-bound `listener` until `shutdown` is cancelled.
///
/// Binds nothing. The caller owns bind failure. No health service.
pub fn spawn(
    listener: TcpListener,
    engine: Arc<dyn QueryEngine>,
    authorizer: Arc<dyn Authorizer>,
    shutdown: &CancellationToken,
) -> ServiceTask {
    if let Ok(addr) = listener.local_addr() {
        tracing::info!(listen = %addr, "query serving listening");
    }
    let svc = StairFlightService::new(engine, authorizer);
    ServiceTask::spawn_child(QUERY_FLIGHT_TASK, shutdown, move |token| async move {
        let served = Server::builder()
            .add_service(svc)
            .serve_with_incoming_shutdown(
                TcpIncoming::from(listener).with_nodelay(Some(true)),
                token.cancelled_owned(),
            )
            .await;
        if let Err(err) = served {
            tracing::error!(
                error = &err as &dyn std::error::Error,
                "query flight server stopped with an error",
            );
        }
    })
}
