// SPDX-License-Identifier: Apache-2.0
//! Worker-side membership: register → activate → heartbeat
//! (`PHASE1_P1.5_WORKER_HOST.md` §11).

use std::time::Duration;

use stair_control::ids::WorkerId;
use stair_control::pb;
use stair_control::pb::control::stair_control_client::StairControlClient;
use stair_control::{Credential, CredentialClient};
use stair_rt::{CancellationToken, ServiceTask};
use tokio::time::{MissedTickBehavior, timeout};
use tonic::service::Interceptor;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::Channel;
use tonic::{Code, Request, Status};

use crate::config::Config;

/// The wait after a failed heartbeat or register, so a new leader is found soon (P13.11 E2).
const CONTROLLER_RETRY: Duration = Duration::from_secs(1);

/// How often a starting worker sends a register that is refused. While nobody answers it, the
/// attempts do not count.
const REGISTER_ATTEMPTS: u32 = 60;

/// Membership boot / heartbeat failure.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum MembershipError {
    /// Initial register retries exhausted.
    #[error("register worker failed: {0}")]
    Register(#[from] tonic::Status),
}

/// Adds the bootstrap token and the worker identity to every control call. `intercept()` hides
/// its type, so this names it for the fields and impls that hold a [`Controller`].
#[derive(Clone)]
pub(crate) struct ControlAuth(CredentialClient);

impl Interceptor for ControlAuth {
    fn call(&mut self, request: Request<()>) -> Result<Request<()>, Status> {
        self.0.intercept().call(request)
    }
}

/// The controller client every worker call site holds (P12.44 § 3 construction).
pub(crate) type Controller = StairControlClient<InterceptedService<Channel, ControlAuth>>;

/// A control client over `channel` that carries `credentials`.
pub(crate) fn controller(channel: Channel, credentials: &CredentialClient) -> Controller {
    StairControlClient::with_interceptor(channel, ControlAuth(credentials.clone()))
}

/// Registers, gives the credential client the worker's id and secret, then activates. While the
/// answer is `Unavailable` nobody leads, so it asks again without limit (P13.11 D4). Any other
/// failure is tried [`REGISTER_ATTEMPTS`] times; exhausted ⇒ error (caller exits 1). `None`
/// when `shutdown` fires first.
pub async fn register_and_activate(
    config: &Config,
    channel: Channel,
    credentials: &CredentialClient,
    shutdown: &CancellationToken,
) -> Result<Option<(WorkerId, Duration, Controller, bool)>, MembershipError> {
    let mut client = controller(channel, credentials);
    let registered = tokio::select! {
        biased;
        () = shutdown.cancelled() => return Ok(None),
        registered = register_at_boot(&mut client, config, credentials) => registered,
    };
    let resp = registered.map_err(MembershipError::Register)?;
    Ok(Some((
        WorkerId::new(resp.worker_id),
        Duration::from_millis(resp.heartbeat_interval_millis.max(1)),
        client,
        resp.lake_engine,
    )))
}

async fn register_at_boot(
    client: &mut Controller,
    config: &Config,
    credentials: &CredentialClient,
) -> Result<pb::control::RegisterWorkerResponse, Status> {
    let mut refused = 0;
    loop {
        let status = match register(client, config, credentials).await {
            Ok(resp) => return Ok(resp),
            Err(status) => status,
        };
        if status.code() != Code::Unavailable {
            refused += 1;
            if refused == REGISTER_ATTEMPTS {
                return Err(status);
            }
        }
        tracing::warn!(error = %status, "register failed; retrying");
        tokio::time::sleep(CONTROLLER_RETRY).await;
    }
}

/// The registration this worker sends, first time and after a controller restart. It carries
/// the Flight SQL port so the controller can hand the address to the Table API (P13.1 D19).
async fn registration(config: &Config) -> Result<pb::control::RegisterWorkerRequest, Status> {
    // Without a route to the controller nobody can be asked, so the caller's retry applies.
    let host = config
        .register_host()
        .await
        .map_err(|err| Status::unavailable(format!("no address to register: {err}")))?;
    Ok(pb::control::RegisterWorkerRequest {
        host: Some(pb::common::HostAddress {
            host,
            port: u32::from(config.listen.port()),
        }),
        slots: config.slots,
        resource_group: config.resource_group.clone(),
        version: config.version.clone(),
        query_port: config
            .query
            .as_ref()
            .map_or(0, |query| u32::from(query.listen.port())),
    })
}

/// Heartbeat timer. Failure warns and continues; `NOT_FOUND` ⇒ re-register.
pub fn spawn_heartbeat(
    mut client: Controller,
    mut worker_id: WorkerId,
    interval: Duration,
    config: Config,
    credentials: CredentialClient,
    parent: &CancellationToken,
) -> ServiceTask {
    ServiceTask::spawn_child("membership", parent, move |token| async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        ticker.tick().await;
        loop {
            tokio::select! {
                biased;
                () = token.cancelled() => return,
                _ = ticker.tick() => {
                    let send = client.heartbeat(pb::control::HeartbeatRequest {
                        worker_id: worker_id.get(),
                    });
                    let failed = match timeout(interval * 3, send).await {
                        Ok(Ok(_)) => false,
                        Ok(Err(status)) if status.code() == Code::NotFound => {
                            tracing::warn!("heartbeat NOT_FOUND; re-registering");
                            match register(&mut client, &config, &credentials).await {
                                Ok(resp) => {
                                    worker_id = WorkerId::new(resp.worker_id);
                                    false
                                }
                                Err(err) => {
                                    tracing::warn!(error = %err, "re-register failed");
                                    true
                                }
                            }
                        }
                        Ok(Err(status)) => {
                            tracing::warn!(error = %status, "heartbeat failed");
                            true
                        }
                        Err(_) => {
                            tracing::warn!("heartbeat timed out");
                            true
                        }
                    };
                    if failed {
                        ticker.reset_after(CONTROLLER_RETRY.min(interval));
                    }
                }
            }
        }
    })
}

/// One register and activate: at boot, and again when a controller no longer knows this worker.
async fn register(
    client: &mut Controller,
    config: &Config,
    credentials: &CredentialClient,
) -> Result<pb::control::RegisterWorkerResponse, Status> {
    let mut resp = client
        .register_worker(registration(config).await?)
        .await?
        .into_inner();
    credentials.set_worker(
        resp.worker_id.to_string(),
        Credential::new(std::mem::take(&mut resp.worker_secret)),
    );
    client
        .activate_worker(pb::control::ActivateWorkerRequest {
            worker_id: resp.worker_id,
        })
        .await?;
    Ok(resp)
}

#[cfg(test)]
mod tests {
    use tokio::net::TcpListener;
    use tokio::time::Instant;
    use tonic::transport::server::TcpIncoming;
    use tonic::transport::{Endpoint, Server};

    use super::*;
    use crate::control_fake::{FakeControl, idle_client};

    #[tokio::test]
    async fn p1311_a_failed_heartbeat_is_sent_again_after_a_second() {
        // Each failed call makes the lazy channel connect again, so an accept marks a beat.
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = format!("http://{}", listener.local_addr().expect("addr"));
        let channel = Endpoint::from_shared(address.clone())
            .expect("endpoint")
            .connect_lazy();
        let root = CancellationToken::new();
        let heartbeat = spawn_heartbeat(
            controller(channel, &idle_client()),
            WorkerId::new(1),
            Duration::from_secs(4),
            Config::new(address),
            idle_client(),
            &root,
        );

        let beat = async || {
            drop(listener.accept().await.expect("accept"));
            Instant::now()
        };
        let beats = timeout(Duration::from_secs(20), async {
            (beat().await, beat().await)
        });
        let (first, second) = beats.await.expect("two beats");

        let gap = second - first;
        assert!(
            (Duration::from_millis(900)..Duration::from_secs(3)).contains(&gap),
            "{gap:?}"
        );
        heartbeat.shutdown().await.expect("joins");
    }

    /// An address on which nothing listens yet.
    async fn free_addr() -> std::net::SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        listener.local_addr().expect("addr")
    }

    async fn boot(
        config: &Config,
        shutdown: &CancellationToken,
    ) -> Result<Option<(WorkerId, Duration, Controller, bool)>, MembershipError> {
        let url = format!("http://{}", config.controller_addr);
        let channel = Endpoint::from_shared(url).expect("endpoint").connect_lazy();
        register_and_activate(config, channel, &idle_client(), shutdown).await
    }

    #[tokio::test(start_paused = true)]
    async fn membership_wait_reaches_a_controller_that_listens_after_15_seconds() {
        let addr = free_addr().await;
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(15)).await;
            let listener = TcpListener::bind(addr).await.expect("bind late");
            FakeControl::default().serve_on(listener);
        });

        let config = Config::new(addr.to_string());
        let start = Instant::now();
        let registered = boot(&config, &CancellationToken::new()).await;

        let (worker_id, ..) = registered.expect("registers").expect("not stopped");
        assert_eq!(worker_id.get(), 1);
        assert!(start.elapsed() >= Duration::from_secs(15));
    }

    /// P13.11 V29: a controller nobody answers for is asked far longer than a refusing one.
    #[tokio::test(start_paused = true)]
    async fn p1311_a_register_nobody_answers_is_sent_again_without_limit() {
        let config = Config::new(free_addr().await.to_string());

        let shutdown = CancellationToken::new();
        let booted = timeout(Duration::from_secs(3600), boot(&config, &shutdown));

        assert!(booted.await.is_err(), "it gave up");
    }

    #[tokio::test(start_paused = true)]
    async fn membership_wait_gives_up_after_the_last_attempt() {
        // A server without the control service refuses the register.
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let (_reporter, health) = tonic_health::server::health_reporter();
        tokio::spawn(
            Server::builder()
                .add_service(health)
                .serve_with_incoming(TcpIncoming::from(listener)),
        );

        let config = Config::new(addr.to_string());
        let start = Instant::now();
        let registered = boot(&config, &CancellationToken::new()).await;

        assert!(
            matches!(registered, Err(MembershipError::Register(_))),
            "must end in a register error"
        );
        let waited = CONTROLLER_RETRY * (REGISTER_ATTEMPTS - 1);
        assert!(start.elapsed() >= waited);
        assert!(start.elapsed() < waited + CONTROLLER_RETRY);
    }

    #[tokio::test(start_paused = true)]
    async fn membership_wait_ends_at_once_on_shutdown() {
        let config = Config::new(free_addr().await.to_string());
        let shutdown = CancellationToken::new();
        let stop = shutdown.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(2500)).await;
            stop.cancel();
        });

        let start = Instant::now();
        let registered = boot(&config, &shutdown).await;

        assert!(registered.expect("no error").is_none());
        assert!(start.elapsed() < Duration::from_secs(3));
    }
}
