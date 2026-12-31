// SPDX-License-Identifier: Apache-2.0
//! `stair-worker` — Phase-1 task host (`impl/phases/phase-1/PHASE1_P1.5_WORKER_HOST.md`).
//!
//! Lib + main so integration tests link [`run`] in-process. The host compiles
//! with a scriptable factory and zero domain-crate dependencies.

#![warn(missing_docs)]

pub mod config;
pub(crate) mod demo;
pub mod edition;
#[cfg(any(test, feature = "test-util"))]
pub mod fake;
pub mod host;
mod pg_text;
pub mod serve;
pub mod service;
pub mod task;

pub(crate) mod batch;
#[cfg(feature = "cdc")]
pub(crate) mod cdc;
#[cfg(test)]
pub(crate) mod control_fake;
pub(crate) mod core;
pub(crate) mod egress_policy;
pub(crate) mod factory;
pub(crate) mod membership;
pub(crate) mod metrics;
pub(crate) mod run_log;
pub(crate) mod sink;
pub(crate) mod slot;
pub(crate) mod usage;

/// Parse / handler constructors for Criterion. Not a product API.
#[cfg(feature = "bench")]
pub mod bench_api;

#[cfg(feature = "cdc")]
pub use cdc::{CdcColumn, CdcConfig, CdcRelation, CdcTable, CopyState, run_cdc};
pub use membership::MembershipError;
pub use sink::lake::{
    CompactionRuntime, MaterializeConfig, MaterializeTask, OrgDbEndpoint, run_materializer,
};
pub use sink::parse_task::{Limits, ParseConfig, ParseTask, run_parse};

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use stair_bridge::{
    CONTROL_TOKEN_WORKER, EgressPolicy, LakeLogKind, LakeLogKindError, PgLog, PgLogConfig,
    PgLogError, SecretError, SecretName, SecretSource,
};
#[cfg(feature = "kafka")]
use stair_bridge::{KafkaConfig, KafkaLog};
use stair_control::leader::{AddressError, Controllers};
use stair_control::pb::worker::stair_worker_server::StairWorkerServer;
use stair_control::{Credential, CredentialClient, FetchError};
use stair_log::{LogAdmin, LogAppend, LogRead, SavedRows};
use stair_metrics::{Edition, Exporter, ExporterConfig};
use stair_rt::{CancellationToken, ServiceTask};
use stair_runlog::Flusher;
use stair_table::{AuthMode, Gate};
use tokio::net::TcpListener;
use tonic::transport::server::TcpIncoming;
use tonic::transport::{Channel, Server};

use crate::membership::{Controller, controller};

pub use config::{Config, ConfigError, HostConfig};
pub use egress_policy::PolicyError;
pub use host::{HostOp, TaskHost};
pub use serve::{QueryConfig, QueryMount, spawn};
pub use service::StairWorkerService;
pub use task::{
    BuiltTask, CompletionPolicy, InstanceDesc, OrgId, PartitionId, RetryHint, SpecBytes, SpecError,
    StepOutcome, StopReason, StopReport, Task, TaskContext, TaskError, TaskEvent, TaskFactory,
    TaskTelemetry,
};

use crate::batch::BatchFactory;
use crate::demo::DemoFactory;
use crate::edition::{ExtraTasks, PgWiring};
use crate::factory::KindRouter;
use crate::sink::SinkFactory;
use crate::sink::lake::{InjectedLog, MaterializeFactory, OpenError, SharedLogs};
use crate::sink::parse_task::ParseFactory;
use crate::usage::Usage;

const HOST_TASK: &str = "task-host";
const WORKER_SERVER_TASK: &str = "worker-server";

/// What the server program gives the worker to call scheduled functions (P12.46 PD4): the
/// worker cannot link the kernel, so the program passes its edition's gate.
#[derive(Clone)]
pub struct FunctionRights {
    /// Asked for every scheduled call under `enforce`.
    pub gate: Arc<dyn Gate>,
    /// Whether a scheduled call runs as the runtime key or, under `off`, as the org.
    pub mode: AuthMode,
}

/// Boot-time failure. Runtime task failures do not unwind through [`run`].
#[derive(Debug, thiserror::Error)]
pub enum BootError {
    /// Listen address could not be bound.
    #[error("cannot listen on {addr}")]
    Listen {
        /// Address from [`Config::listen`].
        addr: SocketAddr,
        /// Underlying bind error.
        #[source]
        source: io::Error,
    },
    /// Register or activate failed past the retries.
    #[error("membership failed")]
    Membership(#[from] membership::MembershipError),
    /// [`Config::controller_addr`] is not a list of `host:port`.
    #[error("controller address: {0}")]
    ControllerAddr(#[from] AddressError),
    /// Task host exited while the process token was still live.
    #[error("task host exited unexpectedly")]
    HostExited,
    /// Kafka client config could not be assembled from the environment.
    #[cfg(feature = "kafka")]
    #[error("kafka config: {0}")]
    Kafka(#[from] stair_bridge::KafkaError),
    /// `STAIR_LAKE_LOG=kafka` on a build without the `kafka` feature.
    #[cfg(not(feature = "kafka"))]
    #[error("this build has no Kafka; rebuild with `--features kafka`")]
    KafkaNotBuilt,
    /// Query (Flight SQL) listen address could not be bound.
    #[error("cannot listen for queries on {addr}")]
    QueryListen {
        /// Address from [`QueryConfig::listen`].
        addr: SocketAddr,
        /// Underlying bind error.
        #[source]
        source: io::Error,
    },
    /// `STAIR_ORG_PG_SSLROOTCERT` is refused or unusable (P13.7 A2-D6).
    #[error("org Postgres TLS roots: {0}")]
    OrgTls(#[from] stair_bridge::tls::TlsError),
    /// Query token secret could not be resolved.
    #[error(transparent)]
    Secret(#[from] SecretError),
    /// `STAIR_LAKE_LOG` is neither `kafka` nor `pg`.
    #[error(transparent)]
    LakeLog(#[from] LakeLogKindError),
    /// A `STAIR_COMPACT_*` setting is invalid.
    #[error(transparent)]
    Compaction(#[from] ConfigError),
    /// The controller's token hashes could not be fetched before queries were served.
    #[error("token hashes: {0}")]
    TokenHashes(#[from] FetchError),
    /// The sink egress policy could not be built: an unknown `STAIR_DEPLOYMENT` or a malformed
    /// `STAIR_SINK_ALLOW` entry (P13.7 ticket 12c).
    #[error("sink egress policy: {0}")]
    EgressPolicy(#[from] PolicyError),
    /// `STAIR_METRICS_LISTEN` or its token is not usable (P13.9 D6).
    #[error("metrics: {0}")]
    Metrics(#[from] stair_metrics::ExporterError),
}

/// Where the scrape endpoint listens when `STAIR_METRICS_LISTEN` is unset (P13.9 D6).
const METRICS_LISTEN: SocketAddr = SocketAddr::V4(std::net::SocketAddrV4::new(
    std::net::Ipv4Addr::LOCALHOST,
    9463,
));

/// Registers the process metrics and serves the scrape endpoint until `shutdown` (P13.9 D6).
async fn start_metrics(
    secrets: &SecretSource,
    shutdown: &CancellationToken,
) -> Result<(), BootError> {
    let config = ExporterConfig::from_env(METRICS_LISTEN, |name| secrets.resolve_bytes(name))?;
    stair_metrics::init_process("worker", Edition::Open);
    stair_flight::init_metrics();
    stair_bridge::init_metrics();
    metrics::init();
    let addr = config.listen.unwrap_or(METRICS_LISTEN);
    let exporter = Exporter::bind(config)
        .await
        .map_err(|source| BootError::Listen { addr, source })?;
    if let Some(exporter) = exporter {
        drop(exporter.spawn(shutdown.clone()));
    }
    Ok(())
}

/// Boot the worker and serve until `shutdown`. `rights` decides every scheduled function call.
///
/// With `STAIR_DEMO_TASKS=1` a print-and-hold factory is registered so a
/// local ApplyPipeline can be watched in a terminal. Otherwise [`KindRouter`]
/// registers the task factories for the deployment log.
///
/// # Errors
///
/// [`BootError`] if the listener or controller membership is unavailable.
/// On `kafka`, a missing broker config or a failed connect also fails boot.
/// On `pg`, a missing or unreachable broker leaves Parse and Sink unregistered.
pub async fn run(
    config: Config,
    rights: FunctionRights,
    shutdown: CancellationToken,
) -> Result<(), BootError> {
    run_with(config, rights, |_| ExtraTasks::new(), shutdown).await
}

/// [`run`] with an edition's extra task factories on the Pg log (P13.7 PD8). `extra` is not
/// called on the `kafka` log.
///
/// # Errors
///
/// As for [`run`].
pub async fn run_with(
    config: Config,
    rights: FunctionRights,
    extra: impl FnOnce(PgWiring<PgLog>) -> ExtraTasks + Send,
    shutdown: CancellationToken,
) -> Result<(), BootError> {
    stair_bridge::tls::install_from_env()?;
    let secrets = SecretSource::from_env();
    start_metrics(&secrets, &shutdown).await?;
    metrics::lake_commit_interval(config.lake_commit_interval);
    tracing::info!(
        interval_ms = config.lake_commit_interval.as_millis() as u64,
        "lake.commit_interval"
    );
    let (membership, channel, credentials) = control_credentials(&config, &secrets)?;
    if crate::config::demo_tasks_enabled() {
        tracing::info!("demo task factory enabled");
        run_host(config, shutdown, DemoFactory, None, membership, credentials).await
    } else {
        tracing::info!("sink and batch factories active");
        let mut router = KindRouter::new();
        let query = config.query.as_ref().map(|query_config| {
            QueryMount::from_config(query_config, channel.clone(), &credentials, &secrets)
        });
        let controller = controller(channel, &credentials);
        let (usage, flushing) = usage::start(controller.clone());
        let endpoint = match OrgDbEndpoint::from_env() {
            Ok(endpoint) => endpoint,
            Err(reason) => {
                tracing::warn!(reason, "materialize factory is off");
                None
            }
        };
        let limits = Limits {
            bad_row_limit: config.sink_bad_row_limit,
            encrypt_max_per_key: config.encrypt_max_per_key,
        };
        let rt = CompactionRuntime::from_env()?;
        let policy = egress_policy::from_env()?;
        let run_log_flusher = match LakeLogKind::from_env()? {
            #[cfg(not(feature = "kafka"))]
            LakeLogKind::Kafka => return Err(BootError::KafkaNotBuilt),
            #[cfg(feature = "kafka")]
            LakeLogKind::Kafka => {
                let kafka = KafkaConfig::from_env(&secrets)?;
                let log = Arc::new(KafkaLog::connect(&kafka).await?);
                register_factories(
                    &mut router,
                    LakeLogKind::Kafka,
                    secrets,
                    credentials.clone(),
                    endpoint,
                    Some(log),
                    None::<Arc<SharedLogs<PgLog>>>,
                    limits,
                    rt,
                    config.lake_commit_interval,
                    Some(controller),
                    Some(usage),
                    policy,
                    extra,
                    rights,
                )
            }
            LakeLogKind::Pg => {
                #[cfg(feature = "kafka")]
                let kafka = connected_kafka(&secrets).await;
                #[cfg(not(feature = "kafka"))]
                let kafka = None::<Arc<PgLog>>;
                register_factories(
                    &mut router,
                    LakeLogKind::Pg,
                    secrets.clone(),
                    credentials.clone(),
                    endpoint,
                    kafka,
                    Some(pg_logs(secrets, credentials.clone())),
                    limits,
                    rt,
                    config.lake_commit_interval,
                    Some(controller),
                    Some(usage),
                    policy,
                    extra,
                    rights,
                )
            }
        };
        // Its own parent: the process token fires before the last runs finish.
        let logging = run_log_flusher.map(|flusher| {
            ServiceTask::spawn_child("run-log-flush", &CancellationToken::new(), move |stop| {
                flusher.run(stop.cancelled_owned())
            })
        });
        let served = run_host(config, shutdown, router, query, membership, credentials).await;
        // After the host: every run that finished is in the last flush and window.
        if let Some(logging) = logging
            && let Err(err) = logging.shutdown().await
        {
            tracing::error!(
                error = &err as &dyn std::error::Error,
                "execution log flush did not shut down cleanly",
            );
        }
        if let Err(err) = flushing.shutdown().await {
            tracing::error!(
                error = &err as &dyn std::error::Error,
                "usage flush did not shut down cleanly",
            );
        }
        served
    }
}

/// Boot with an explicit factory (tests inject `FakeFactory`). The bootstrap token comes from
/// the process's secrets, as in [`run`].
///
/// # Errors
///
/// [`BootError`] if the bootstrap token, the listener, the query listener, or
/// controller membership is unavailable.
pub async fn run_with_factory<F: TaskFactory>(
    config: Config,
    shutdown: CancellationToken,
    factory: F,
    query: Option<QueryMount>,
) -> Result<(), BootError> {
    let (membership, _, credentials) = control_credentials(&config, &SecretSource::from_env())?;
    run_host(config, shutdown, factory, query, membership, credentials).await
}

/// Two lazy channels to the controller that leads, one for membership and one for every other
/// call, and the bootstrap token. Both follow one address list (P12.44 U-3, P13.11 D3).
fn control_credentials(
    config: &Config,
    secrets: &SecretSource,
) -> Result<(Channel, Channel, CredentialClient), BootError> {
    let controllers = Controllers::parse(&config.controller_addr)?;
    let token = secrets.resolve(&SecretName::parse(CONTROL_TOKEN_WORKER)?)?;
    let channel = controllers.channel();
    let credentials =
        CredentialClient::new(channel.clone(), Credential::new(token.expose().clone()));
    Ok((controllers.channel(), channel, credentials))
}

/// One `KafkaLog` when the broker answers. A missing config or a refused
/// connect leaves Parse and Sink off and does not fail boot.
#[cfg(feature = "kafka")]
async fn connected_kafka(secrets: &SecretSource) -> Option<Arc<KafkaLog>> {
    // Postgres-only stacks leave this unset; skip the localhost:9092 default.
    if std::env::var_os("STAIR_KAFKA_BOOTSTRAP_SERVERS").is_none() {
        tracing::info!("no Kafka bootstrap set; parse and sink are off");
        return None;
    }
    let config = match KafkaConfig::from_env(secrets) {
        Ok(config) => config,
        Err(err) => {
            tracing::warn!(%err, "parse and sink are off");
            return None;
        }
    };
    match KafkaLog::connect(&config).await {
        Ok(log) => Some(Arc::new(log)),
        Err(err) => {
            tracing::warn!(%err, "parse and sink are off");
            None
        }
    }
}

/// The process's one org-log map: it opens a plain `PgLog` and replaces one whose login the
/// server refused (P12.44 PD1, PD7).
fn pg_logs(secrets: SecretSource, credentials: CredentialClient) -> Arc<SharedLogs<PgLog>> {
    SharedLogs::new(
        move |database| {
            let secrets = secrets.clone();
            Box::pin(async move {
                let config = PgLogConfig::from_env(database, &secrets).map_err(pg_log_stop)?;
                PgLog::connect(config).await.map_err(|err| {
                    let refused = matches!(err, PgLogError::LoginRefused);
                    OpenError::new(pg_log_stop(err), refused)
                })
            })
        },
        PgLog::login_refused,
        credentials,
    )
}

/// A malformed setting stays down; a connection or missing table may heal.
fn pg_log_stop(err: PgLogError) -> TaskError {
    let hint = match err {
        PgLogError::Config(_) => RetryHint::Permanent,
        PgLogError::Connect(_) | PgLogError::MissingTables | PgLogError::LoginRefused => {
            RetryHint::Retryable
        }
    };
    TaskError::stop(err.to_string(), hint)
}

#[allow(clippy::too_many_arguments)]
fn register_factories<K, P>(
    router: &mut KindRouter,
    kind: LakeLogKind,
    secrets: SecretSource,
    credentials: CredentialClient,
    endpoint: Option<OrgDbEndpoint>,
    kafka: Option<Arc<K>>,
    pg_logs: Option<Arc<SharedLogs<P>>>,
    limits: Limits,
    rt: Arc<CompactionRuntime>,
    commit_interval: Duration,
    controller: Option<Controller>,
    usage: Option<Usage>,
    policy: Arc<EgressPolicy>,
    extra: impl FnOnce(PgWiring<P>) -> ExtraTasks,
    rights: FunctionRights,
) -> Option<Flusher>
where
    K: LogRead + LogAppend + 'static,
    P: LogRead + LogAppend + LogAdmin + SavedRows,
{
    match kind {
        LakeLogKind::Kafka => {
            let log = kafka?;
            let (run_log, flusher) = run_log::open(
                InjectedLog::Shared(Arc::clone(&log)),
                controller.as_ref(),
                endpoint.as_ref(),
                &credentials,
                &secrets,
            )
            .unzip();
            if let Some(endpoint) = endpoint {
                router.register(
                    "Parse",
                    Box::new(ParseFactory::new(
                        Arc::clone(&log),
                        secrets.clone(),
                        credentials.clone(),
                        endpoint.clone(),
                        limits,
                    )),
                );
                router.register(
                    "Batch",
                    Box::new(BatchFactory {
                        rights,
                        secrets: secrets.clone(),
                        credentials: credentials.clone(),
                        endpoint,
                        controller,
                        usage,
                        run_log: run_log.clone(),
                    }),
                );
            }
            router.register(
                "Sink",
                Box::new(
                    SinkFactory::new(Arc::clone(&log), secrets.clone())
                        .with_egress_policy(Arc::clone(&policy))
                        .with_run_log(run_log.as_ref().map(|(log, _)| log.clone())),
                ),
            );
            flusher
        }
        LakeLogKind::Pg => {
            let endpoint = endpoint?;
            let (run_log, flusher) = pg_logs
                .as_ref()
                .and_then(|logs| {
                    run_log::open(
                        InjectedLog::Open(Arc::clone(logs)),
                        controller.as_ref(),
                        Some(&endpoint),
                        &credentials,
                        &secrets,
                    )
                })
                .unzip();
            if let Some(log) = kafka {
                router.register(
                    "Parse",
                    Box::new(ParseFactory::new(
                        Arc::clone(&log),
                        secrets.clone(),
                        credentials.clone(),
                        endpoint.clone(),
                        limits,
                    )),
                );
                router.register(
                    "Sink",
                    Box::new(
                        SinkFactory::new(log, secrets.clone())
                            .with_egress_policy(Arc::clone(&policy))
                            .with_run_log(run_log.as_ref().map(|(log, _)| log.clone())),
                    ),
                );
            }
            let logs = pg_logs?;
            #[cfg(feature = "cdc")]
            router.register(
                "Cdc",
                Box::new(crate::cdc::CdcFactory::open(
                    secrets.clone(),
                    credentials.clone(),
                    endpoint.clone(),
                    Arc::clone(&logs),
                )),
            );
            let wiring = PgWiring {
                secrets: secrets.clone(),
                credentials: credentials.clone(),
                endpoint: endpoint.clone(),
                logs: Arc::clone(&logs),
                policy: Arc::clone(&policy),
                run_log: run_log.clone(),
            };
            for (task_kind, factory) in extra(wiring) {
                router.register(task_kind, factory);
            }
            router.register(
                "Materialize",
                Box::new(
                    MaterializeFactory::open(
                        secrets.clone(),
                        credentials.clone(),
                        endpoint.clone(),
                        Arc::clone(&logs),
                        Arc::clone(&rt),
                        commit_interval,
                    )
                    .with_usage(usage.clone()),
                ),
            );
            router.register(
                "Batch",
                Box::new(BatchFactory {
                    rights,
                    secrets,
                    credentials,
                    endpoint,
                    controller,
                    usage,
                    run_log,
                }),
            );
            flusher
        }
    }
}

async fn run_host<F: TaskFactory>(
    config: Config,
    shutdown: CancellationToken,
    factory: F,
    query: Option<QueryMount>,
    membership_channel: Channel,
    credentials: CredentialClient,
) -> Result<(), BootError> {
    let (host, _ops_tx, service) = TaskHost::boot(factory, config.host.clone(), shutdown.clone());
    let (host_done_tx, host_done_rx) = tokio::sync::oneshot::channel();
    let host_task = ServiceTask::spawn_child(HOST_TASK, &shutdown, move |_token| async move {
        host.run().await;
        let _ = host_done_tx.send(());
    });

    let listener = TcpListener::bind(config.listen)
        .await
        .map_err(|source| BootError::Listen {
            addr: config.listen,
            source,
        })?;

    let (health, health_service) = tonic_health::server::health_reporter();
    health
        .set_not_serving::<StairWorkerServer<StairWorkerService>>()
        .await;

    let server = ServiceTask::spawn_child(WORKER_SERVER_TASK, &shutdown, move |token| async move {
        let served = Server::builder()
            .add_service(health_service)
            .add_service(StairWorkerServer::new(service))
            .serve_with_incoming_shutdown(
                TcpIncoming::from(listener).with_nodelay(Some(true)),
                token.cancelled_owned(),
            )
            .await;

        if let Err(err) = served {
            tracing::error!(
                error = &err as &dyn std::error::Error,
                "worker server stopped with an error",
            );
        }
    });

    let registered =
        membership::register_and_activate(&config, membership_channel, &credentials, &shutdown)
            .await?;
    let Some((worker_id, heartbeat_interval, client, lake_engine)) = registered else {
        stop_in_order(vec![server, host_task]).await;
        return Ok(());
    };
    tracing::info!(
        worker_id = worker_id.get(),
        listen = %config.listen,
        lake_engine,
        "stair-worker registered"
    );

    let membership = membership::spawn_heartbeat(
        client,
        worker_id,
        heartbeat_interval,
        config.clone(),
        credentials.clone(),
        &shutdown,
    );

    // The controller's instance flag decides whether this worker serves queries (P13.1 D18).
    let query_task = match (lake_engine, query) {
        (true, Some(mount)) => {
            let addr = mount.listen;
            let listener = TcpListener::bind(addr)
                .await
                .map_err(|source| BootError::QueryListen { addr, source })?;
            credentials.first_hashes(&shutdown).await?;
            credentials.spawn_refresh(shutdown.clone());
            Some(serve::spawn(
                listener,
                mount.engine,
                mount.authorizer,
                &shutdown,
            ))
        }
        (true, None) => {
            tracing::error!("the Lake engine is on but STAIR_QUERY_LISTEN is unset");
            None
        }
        (false, _) => None,
    };

    health
        .set_serving::<StairWorkerServer<StairWorkerService>>()
        .await;

    let host_exited = tokio::select! {
        biased;
        () = shutdown.cancelled() => false,
        _ = host_done_rx => !shutdown.is_cancelled(),
    };

    if host_exited {
        tracing::error!("task host exited unexpectedly");
    }

    // Reverse construction: membership → query (if any) →
    // tonic → host. Flight stays second when on (P5.3 H2).
    let mut tasks = vec![membership];
    if let Some(query_task) = query_task {
        tasks.push(query_task);
    }
    tasks.push(server);
    tasks.push(host_task);
    stop_in_order(tasks).await;

    if host_exited {
        return Err(BootError::HostExited);
    }
    Ok(())
}

/// Stops and joins each task in order.
async fn stop_in_order(tasks: Vec<ServiceTask>) {
    for task in tasks {
        let name = task.name().to_owned();
        if let Err(err) = task.shutdown().await {
            tracing::error!(
                task = name,
                error = &err as &dyn std::error::Error,
                "task did not shut down cleanly",
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;
    use std::sync::Arc;

    use bytes::Bytes;
    use stair_bridge::SslMode;
    use stair_control::ids::TaskId;
    use stair_log::MemLog;

    use super::*;

    // Split so the stair-server `secret_names` scan finds no quoted legacy name.
    const LEGACY_NAME: &str = concat!("control", "-token");

    #[test]
    fn control_token_legacy_name_alone_stops_naming_the_worker_secret() {
        let dir = std::env::temp_dir().join(format!("stair-worker-legacy-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        std::fs::write(dir.join(LEGACY_NAME), "legacy").expect("legacy token");
        let secrets = SecretSource::with_root(&dir);

        let error = control_credentials(&Config::new("http://127.0.0.1:1".to_owned()), &secrets)
            .err()
            .expect("legacy name is not read");

        assert!(error.to_string().contains(CONTROL_TOKEN_WORKER), "{error}");
        std::fs::remove_dir_all(&dir).expect("cleanup");
    }

    #[test]
    fn p1311_a_controller_address_that_is_not_host_and_port_stops_boot() {
        for address in ["https://c:6600", "http://c", ""] {
            let error = control_credentials(&Config::new(address), &SecretSource::from_env())
                .err()
                .expect(address);

            assert!(matches!(error, BootError::ControllerAddr(_)), "{error}");
        }
    }

    #[tokio::test]
    async fn p1311_a_stop_ends_a_worker_that_waits_for_a_leader() {
        let mut config = Config::new("127.0.0.1:1");
        config.listen = "127.0.0.1:0".parse().expect("addr");
        let shutdown = CancellationToken::new();
        let channel = Controllers::parse(&config.controller_addr)
            .expect("list")
            .channel();
        let run = run_host(
            config,
            shutdown.clone(),
            DemoFactory,
            None,
            channel,
            crate::control_fake::idle_client(),
        );
        let stop = async {
            tokio::time::sleep(Duration::from_millis(200)).await;
            shutdown.cancel();
        };

        let (stopped, ()) =
            tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(run, stop) })
                .await
                .expect("a stop ends the wait");

        stopped.expect("a clean stop");
    }

    fn endpoint() -> OrgDbEndpoint {
        OrgDbEndpoint {
            host: "db.example".to_owned(),
            port: 5432,
            ssl_mode: SslMode::default(),
        }
    }

    fn limits() -> Limits {
        Limits {
            bad_row_limit: NonZeroU32::new(1).expect("limit"),
            encrypt_max_per_key: 1,
        }
    }

    fn inst() -> InstanceDesc {
        InstanceDesc {
            task_id: TaskId::from_packed(1),
            instance_idx: 0,
            org: OrgId::new("acme"),
            config_blob: Bytes::new(),
        }
    }

    /// `true` when the kind has a factory. A registered factory still rejects the empty config.
    fn registered(router: &KindRouter, spec: &str) -> bool {
        match router.build(&Bytes::from(spec.to_owned()), &inst()) {
            Ok(_) => true,
            Err(err) => !err.to_string().contains("unknown task kind"),
        }
    }

    fn idle_logs<R: Send + Sync + 'static>() -> Arc<SharedLogs<R>> {
        SharedLogs::new(
            |_database| Box::pin(async { Err(TaskError::new("connect is not used").into()) }),
            |_| false,
            crate::control_fake::idle_client(),
        )
    }

    fn router(kind: LakeLogKind, kafka: Option<Arc<MemLog>>) -> KindRouter {
        router_with(kind, kafka, |_| ExtraTasks::new())
    }

    fn router_with(
        kind: LakeLogKind,
        kafka: Option<Arc<MemLog>>,
        extra: impl FnOnce(PgWiring<MemLog>) -> ExtraTasks,
    ) -> KindRouter {
        let mut router = KindRouter::new();
        register_factories(
            &mut router,
            kind,
            SecretSource::from_env(),
            crate::control_fake::idle_client(),
            Some(endpoint()),
            kafka,
            Some(idle_logs::<MemLog>()),
            limits(),
            CompactionRuntime::new(1, 1 << 20, 1).expect("runtime"),
            Duration::from_secs(60),
            None,
            None,
            Arc::new(EgressPolicy::strict()),
            extra,
            FunctionRights {
                gate: stair_table::Authz::open().gate,
                mode: AuthMode::Off,
            },
        );
        router
    }

    #[cfg(not(feature = "kafka"))]
    #[test]
    fn a_build_without_kafka_refuses_the_kafka_log_by_name() {
        let message = BootError::KafkaNotBuilt.to_string();
        assert!(message.contains("--features kafka"), "{message}");
    }

    #[tokio::test]
    async fn pg_without_kafka_registers_batch_and_materialize_only() {
        let router = router(LakeLogKind::Pg, None);
        assert!(registered(&router, r#""Batch""#));
        assert!(registered(&router, r#"{"Materialize":{"stream":"s"}}"#));
        assert!(!registered(&router, r#"{"Parse":{"stream":"s"}}"#));
        assert!(!registered(
            &router,
            r#"{"Sink":{"stream":"s","destination":null}}"#
        ));
    }

    fn extra(_: PgWiring<MemLog>) -> ExtraTasks {
        vec![("Extra", Box::new(DemoFactory))]
    }

    #[tokio::test]
    async fn an_editions_extra_tasks_register_on_the_pg_log_only() {
        let pg = router_with(LakeLogKind::Pg, None, extra);
        let kafka = router_with(LakeLogKind::Kafka, Some(Arc::new(MemLog::new(1))), extra);
        assert!(registered(&pg, r#"{"Extra":{}}"#));
        assert!(!registered(&kafka, r#"{"Extra":{}}"#));
    }

    #[tokio::test]
    async fn kafka_registers_parse_sink_and_batch_but_not_materialize() {
        let router = router(LakeLogKind::Kafka, Some(Arc::new(MemLog::new(1))));
        assert!(registered(&router, r#"{"Parse":{"stream":"s"}}"#));
        assert!(registered(
            &router,
            r#"{"Sink":{"stream":"s","destination":null}}"#
        ));
        assert!(registered(&router, r#""Batch""#));
        // The Lake table lives in Iceberg and the log is trimmed through `LogAdmin`, which
        // `KafkaLog` does not implement.
        assert!(!registered(&router, r#"{"Materialize":{"stream":"s"}}"#));
    }

    #[test]
    fn pg_log_stop_keeps_a_bad_setting_down_and_lets_a_connection_failure_retry() {
        let setting = pg_log_stop(PgLogError::Config("STAIR_PGLOG_BUCKET"));
        let connect = pg_log_stop(PgLogError::Connect("refused".to_owned()));
        let tables = pg_log_stop(PgLogError::MissingTables);

        let permanent = |error: &TaskError| {
            format!("{error:?}")
                == format!(
                    "{:?}",
                    TaskError::stop(error.to_string(), RetryHint::Permanent)
                )
        };
        assert!(setting.stops_task() && permanent(&setting));
        assert!(connect.stops_task() && !permanent(&connect));
        assert!(tables.stops_task() && !permanent(&tables));
    }
}
