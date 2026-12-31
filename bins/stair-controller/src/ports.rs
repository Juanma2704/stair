// SPDX-License-Identifier: Apache-2.0
//! The two listeners, bound once for the life of the process, and what answers on them while
//! this controller does not lead (P13.11 D2, PD2).

use std::io;
use std::net::SocketAddr;
use std::time::Duration;

use stair_control::pb::control::stair_control_server::StairControlServer;
use stair_rt::{CancellationToken, ServiceTask};
use tokio::net::TcpListener;
use tonic::server::NamedService;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;
use tonic_health::ServingStatus;
use tonic_health::pb::health_server::{Health, HealthServer};

use crate::BootError;
use crate::membership::StairControlService;

const WAITING_TASK: &str = "waiting-server";
/// A connection to the waiting server closes after this, so no caller stays on a controller
/// that does not lead.
const WAITING_CONNECTION_AGE: Duration = Duration::from_secs(5);
/// A dead peer must not hold up a takeover.
const WAITING_STOP_WAIT: Duration = Duration::from_millis(500);

/// The control listener and, when configured, the org listener.
pub(crate) struct Ports {
    control: std::net::TcpListener,
    control_addr: SocketAddr,
    org: Option<std::net::TcpListener>,
}

impl Ports {
    /// # Errors
    ///
    /// [`BootError::Listen`] names the address that cannot be bound.
    pub(crate) async fn bind(
        control: SocketAddr,
        org: Option<SocketAddr>,
    ) -> Result<Self, BootError> {
        let org = match org {
            Some(addr) => Some(bind_one(addr).await?),
            None => None,
        };
        Ok(Self {
            control: bind_one(control).await?,
            control_addr: control,
            org,
        })
    }

    /// A port that is bound and cannot be served on, named by the control address.
    pub(crate) fn listen_error(&self, source: io::Error) -> BootError {
        BootError::Listen {
            addr: self.control_addr,
            source,
        }
    }

    /// Another handle on the control socket, for one server. The port stays bound when that
    /// server closes it.
    pub(crate) fn control(&self) -> io::Result<TcpListener> {
        TcpListener::from_std(self.control.try_clone()?)
    }

    /// As [`Self::control`], for the org socket.
    pub(crate) fn org(&self) -> io::Result<Option<TcpListener>> {
        self.org
            .as_ref()
            .map(|org| TcpListener::from_std(org.try_clone()?))
            .transpose()
    }

    /// Serves health on both ports, healthy and not leading, and refuses every other call.
    pub(crate) fn wait(&self, parent: &CancellationToken) -> io::Result<Waiting> {
        let control = self.control()?;
        let org = self.org()?;
        Ok(Waiting(ServiceTask::spawn_child(
            WAITING_TASK,
            parent,
            move |stop| async move {
                let org_stop = stop.clone();
                tokio::join!(serve_waiting(control, stop), async {
                    if let Some(org) = org {
                        serve_waiting(org, org_stop).await;
                    }
                });
            },
        )))
    }
}

async fn bind_one(addr: SocketAddr) -> Result<std::net::TcpListener, BootError> {
    TcpListener::bind(addr)
        .await
        .and_then(TcpListener::into_std)
        .map_err(|source| BootError::Listen { addr, source })
}

/// The health service of both ports: the process is healthy, and `leads` says whether
/// `StairControl` is served here.
pub(crate) async fn health(leads: ServingStatus) -> HealthServer<impl Health> {
    let (reporter, service) = tonic_health::server::health_reporter();
    reporter
        .set_service_status(
            <StairControlServer<StairControlService> as NamedService>::NAME,
            leads,
        )
        .await;
    service
}

async fn serve_waiting(listener: TcpListener, stop: CancellationToken) {
    let served = Server::builder()
        .max_connection_age(WAITING_CONNECTION_AGE)
        .max_connection_age_grace(Duration::ZERO)
        .add_service(health(ServingStatus::NotServing).await)
        .serve_with_incoming_shutdown(
            TcpIncoming::from(listener).with_nodelay(Some(true)),
            stop.cancelled_owned(),
        )
        .await;
    if let Err(err) = served {
        tracing::error!(
            error = &err as &dyn std::error::Error,
            "waiting server stopped with an error",
        );
    }
}

/// The servers of a controller that waits for the lock.
pub(crate) struct Waiting(ServiceTask);

impl Waiting {
    pub(crate) async fn stop(self) {
        self.0.shutdown_within(WAITING_STOP_WAIT).await;
    }
}

#[cfg(test)]
mod tests {
    use stair_control::pb::control::stair_control_client::StairControlClient;
    use stair_control::pb::control::{HeartbeatRequest, stair_control_server::SERVICE_NAME};
    use tonic::Code;
    use tonic::transport::{Channel, Endpoint};
    use tonic_health::pb::HealthCheckRequest;
    use tonic_health::pb::health_check_response::ServingStatus as Wire;
    use tonic_health::pb::health_client::HealthClient;

    use super::*;

    async fn connect(addr: SocketAddr) -> Channel {
        Endpoint::from_shared(format!("http://{addr}"))
            .expect("endpoint")
            .connect()
            .await
            .expect("the port accepts")
    }

    /// Healthy, not leading.
    const WAITING: (i32, i32) = (Wire::Serving as i32, Wire::NotServing as i32);
    const LEADING: (i32, i32) = (Wire::Serving as i32, Wire::Serving as i32);

    /// The process status and the `StairControl` status at `addr`.
    async fn health_of(addr: SocketAddr) -> (i32, i32) {
        let mut client = HealthClient::new(connect(addr).await);
        let mut status = async |service: &str| {
            let request = HealthCheckRequest {
                service: service.to_owned(),
            };
            client
                .check(request)
                .await
                .expect("health")
                .into_inner()
                .status
        };
        (status("").await, status(SERVICE_NAME).await)
    }

    /// V23: both ports answer health while waiting and while leading, a waiting controller
    /// refuses every other call, and no takeover loses a port.
    #[tokio::test]
    async fn p1311_both_ports_stay_open_through_twenty_takeovers() {
        let any = "127.0.0.1:0".parse().expect("addr");
        let ports = Ports::bind(any, Some(any)).await.expect("bind");
        let addrs = [
            ports.control.local_addr().expect("addr"),
            ports.org.as_ref().expect("org").local_addr().expect("addr"),
        ];
        let shutdown = CancellationToken::new();

        for takeover in 0..20 {
            let waiting = ports.wait(&shutdown).expect("wait");
            for addr in addrs {
                assert_eq!(health_of(addr).await, WAITING, "waiting {takeover}");
                let refused = StairControlClient::new(connect(addr).await)
                    .heartbeat(HeartbeatRequest::default())
                    .await
                    .expect_err("a waiting controller serves health only");
                assert_eq!(refused.code(), Code::Unimplemented);
            }
            waiting.stop().await;

            let stop = shutdown.child_token();
            let mut leading = Vec::new();
            for listener in [
                ports.control().expect("control"),
                ports.org().expect("org").expect("bound"),
            ] {
                let server = Server::builder()
                    .add_service(health(ServingStatus::Serving).await)
                    .serve_with_incoming_shutdown(
                        TcpIncoming::from(listener),
                        stop.clone().cancelled_owned(),
                    );
                leading.push(tokio::spawn(server));
            }
            for addr in addrs {
                assert_eq!(health_of(addr).await, LEADING, "leading {takeover}");
            }
            stop.cancel();
            for server in leading {
                server.await.expect("join").expect("serve");
            }
        }
    }
}
