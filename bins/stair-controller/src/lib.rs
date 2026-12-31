// SPDX-License-Identifier: Apache-2.0
//! `stair-controller` — Phase-1 control plane
//! (`impl/phases/phase-1/PHASE1_P1.3_CONTROLLER.md`).
//!
//! Lib + main so integration tests link [`run`] in-process. Construction order
//! is §3.1 (deps before dependents; teardown reverse; tonic server stops first).
//! Health reports process liveness only — not [`QueueStatus`] — so recovery
//! does not look like a crash to Kubernetes.
//!
//! Production placement is [`RenderingPlanner`]; [`EmptyPlanner`] remains the
//! P1.3 probe baseline for tests.

#![warn(missing_docs)]

pub mod admission;
pub(crate) mod cdc;
pub(crate) mod column_types;
pub mod command;
pub mod config;
pub mod credentials;
mod deployment;
pub(crate) mod discovery;
pub mod export;
pub mod install;
mod lead;
pub(crate) mod login;
pub mod r#loop;
pub mod membership;
pub(crate) mod metrics;
pub(crate) mod names;
pub(crate) mod org;
pub mod planner;
mod ports;
mod provision;
pub mod registry;
mod rekey;
pub mod streams;
pub mod table;
mod usage;

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use stair_bridge::SecretSource;
#[cfg(feature = "kafka")]
use stair_bridge::{KafkaConfig, KafkaProvision};
use stair_catalog::{
    AccessTokenStore, AppliedPlanStore, BackendError, CredentialStore, JobSpecStore, LoopCadence,
    LoopColdStart, LostReason, OrgDocumentError, SqlJobSpecStore, UsageError, UsageStore,
    open_usage,
};
use stair_metrics::{Edition, Exporter, ExporterConfig};
use stair_rt::{CancellationToken, ServiceTask, StopOutcome};
use tokio::net::TcpListener;
use tokio::time::Instant;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;
use tonic_health::ServingStatus;

use org::Running;
use ports::Ports;

use credentials::{
    AccessTokenService, CredentialService, Credentials, Identity, OrgIdentity, OrgSetWriter,
    OrgSets, Sealer,
};

// `ReadyWaiters` is deliberately not re-exported: it is `AdmissionHandle`'s
// private plumbing, reachable as `admission::ReadyWaiters` for documentation and
// nothing else.
pub use admission::{
    AdmissionError, AdmissionGate, AdmissionHandle, ApplySpec, CreateType, PhaseOutcome,
    QueueStatus, SpecEntry,
};
pub use command::{CommandReceiver, CommandSender, ControllerCommand};
pub use config::{Config, ConfigError, OrgConfig};
pub use deployment::Deployment;
use export::SinkExport;
pub use install::{InstallError, NoInstallHook, OrgInstallHook, OrgInstallPlan};
pub use r#loop::ControllerLoop;
pub use membership::StairControlService;
pub use org::{LakeWave, StairOrgService, Tenancy};
pub use planner::{
    EmptyPlanner, PROBE_SCOPE, Plan, Planner, RenderingPlanner, ScopeKey, ScopePlan, is_movable,
};
pub use registry::{
    Activated, HostAddress, InvalidHost, Registered, UnknownWorker, WorkerEvent, WorkerEvents,
    WorkerRegistry, WorkerRow, WorkerState,
};
pub use rekey::{RekeyError, rekey, rekey_with};
/// [`Config::new`]'s catalog argument.
pub use stair_catalog::CatalogStoreBackend;
pub use streams::{ControlStreamManager, StreamEvent, root_cause};
pub use usage::{ExportError, OrgRead, UsageExport};

const CONTROL_SERVER_TASK: &str = "control-server";
const ORG_SERVER_TASK: &str = "org-server";
const CDC_TASK: &str = "cdc-reconciler";
const FILES_TASK: &str = "files-boot";
const LOGIN_CLOSE_TASK: &str = "database-login-close";
/// The files step's deadline for one org at boot (Phase 15 § 4.6).
const FILES_BOOT_PER_ORG: std::time::Duration = std::time::Duration::from_secs(30);
/// How long a controller that lost the lead waits for its tasks (P13.11 D12).
const LOST_LEAD_STOP_WAIT: Duration = Duration::from_secs(5);

/// Boot-time failure. Runtime task failures do not unwind through [`run`].
#[derive(Debug, thiserror::Error)]
pub enum BootError {
    /// Catalog open / migrate / load failed.
    #[error("catalog store unavailable")]
    Catalog(#[from] BackendError),
    /// Control or org listen address could not be bound.
    #[error("cannot listen on {addr}")]
    Listen {
        /// Address from [`Config::listen`] or [`Config::org`].
        addr: SocketAddr,
        /// Underlying bind error.
        #[source]
        source: io::Error,
    },
    /// Catalog ownership ended (D19). [`run`] does not return it: it waits for the lock
    /// and leads again (P13.11 D2).
    #[error("catalog ownership lost: {0}")]
    OwnershipLost(LostReason),
    /// The start sweep of unprovisioned org records failed.
    #[error("org record sweep failed")]
    Sweep(#[source] stair_catalog::OrgDocumentError),
    /// The instance binding could not be settled at start (P13.7 A4-D6).
    #[error("instance binding unavailable")]
    Binding(#[source] stair_catalog::OrgDocumentError),
    /// The usage store beside the catalog could not be opened (P20.1 PD5).
    #[error("usage store unavailable")]
    Usage(#[source] UsageError),
    /// A control-plane secret is missing or unusable (P12.44 D8, D9). The text names it.
    #[error("{0}")]
    Secret(String),
    /// `STAIR_METRICS_LISTEN` or its token is not usable (P13.9 D6).
    #[error("metrics: {0}")]
    Metrics(#[from] stair_metrics::ExporterError),
    /// The org server is older than Postgres 16 or its owning role lacks what the controller's
    /// statements need (P13.7 D2, D17). The text names every failed item.
    #[error("org Postgres refused: {0}")]
    OrgServerRefused(String),
}

/// Where the scrape endpoint listens when `STAIR_METRICS_LISTEN` is unset (P13.9 D6).
const METRICS_LISTEN: SocketAddr = SocketAddr::V4(std::net::SocketAddrV4::new(
    std::net::Ipv4Addr::LOCALHOST,
    9462,
));

/// Registers the process metrics and serves the scrape endpoint until `shutdown` (P13.9 D6).
async fn start_metrics(
    secrets: &SecretSource,
    shutdown: &CancellationToken,
) -> Result<(), BootError> {
    let config = ExporterConfig::from_env(METRICS_LISTEN, |name| secrets.resolve_bytes(name))?;
    stair_metrics::init_process("controller", Edition::Open);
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

/// Boot the controller and serve until `shutdown` is cancelled.
///
/// Losing the lead does not end it (R2, C3, P13.11 D2): every owned task is
/// cancelled and joined, and `run` connects again with backoff, takes the
/// lock and a new fence epoch, reloads and serves. A catalog that cannot be
/// reached at boot is retried the same way, and a lock held by another
/// session is waited for (RG-1). Both ports are bound once, and answer health
/// while this controller does not lead.
///
/// # Errors
///
/// [`BootError`] for a catalog error that retrying cannot fix, a listener
/// that cannot bind, or a missing secret. Returns `Ok` after every owned task
/// has been cancelled and joined, or aborted at the stop wait (D12).
pub async fn run(config: Config, shutdown: CancellationToken) -> Result<(), BootError> {
    run_with(config, Arc::new(NoInstallHook), None, None, shutdown).await
}

/// [`run`] with an edition's install hook: it installs and purges what the edition keeps in each
/// org database (P13.7 D5). `sinks` plans the exports of a document's `sinks`; without one they
/// are refused. `usage_export` is the edition's billing exporter, told each hour of
/// usage once it is folded (P20.1 PD16).
///
/// # Errors
///
/// As for [`run`].
pub async fn run_with(
    mut config: Config,
    hook: Arc<dyn OrgInstallHook>,
    sinks: Option<Arc<dyn SinkExport>>,
    usage_export: Option<Arc<dyn UsageExport>>,
    shutdown: CancellationToken,
) -> Result<(), BootError> {
    if let Some(pg) = config.org_db.as_mut() {
        pg.install = hook;
    }
    config.sinks = sinks;
    start_metrics(&config.secrets, &shutdown).await?;
    refuse_old_org_server(config.org_db.as_ref()).await?;
    let catalog = config.catalog.clone();
    let authority = config.authority.clone();
    let ports = Ports::bind(config.listen, config.org.map(|org| org.listen)).await?;
    run_generations(
        &shutdown,
        &ports,
        reconnect::Backoff::new(),
        reconnect::classify,
        move || {
            let (catalog, authority) = (catalog.clone(), authority.clone());
            async move {
                // A takeover lasts from here to the end of the first cut-deploy pass.
                let began = Instant::now();
                SqlJobSpecStore::connect_with(catalog, authority)
                    .await
                    .map(|sql| (Arc::new(sql), began))
            }
        },
        |(sql, _)| sql.fence_epoch(),
        |(sql, began), stop| {
            let (config, export) = (config.clone(), usage_export.clone());
            let ports = &ports;
            serve_generation(config, export, ports, sql, began, stop)
        },
    )
    .await
}

/// One read of the org server and its owning role at start. A server that cannot be reached does
/// not stop the start: every org step reports it, and the server may come up after the controller.
async fn refuse_old_org_server(pg: Option<&config::OrgDbAdmin>) -> Result<(), BootError> {
    let Some(pg) = pg else { return Ok(()) };
    match provision::preflight::start_refusal(pg).await {
        Ok(failed) if failed.is_empty() => Ok(()),
        Ok(failed) => Err(BootError::OrgServerRefused(failed.join("; "))),
        Err(failure) => {
            tracing::warn!(?failure, "org Postgres unread at start");
            Ok(())
        }
    }
}

/// How one serving generation ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ended {
    /// `shutdown` was cancelled.
    Shutdown,
    /// Catalog ownership was lost (D19).
    Lost(LostReason),
}

/// The reconnect loop behind [`run`], generic over how a generation connects
/// and serves so the loop itself can be tested without a server.
async fn run_generations<S, C, CF, E, G, GF>(
    shutdown: &CancellationToken,
    ports: &Ports,
    mut backoff: reconnect::Backoff,
    classify: fn(&BackendError) -> reconnect::Failure,
    mut connect: C,
    epoch: E,
    mut generation: G,
) -> Result<(), BootError>
where
    C: FnMut() -> CF,
    CF: Future<Output = Result<S, BackendError>>,
    E: Fn(&S) -> i64,
    G: FnMut(S, CancellationToken) -> GF,
    GF: Future<Output = Result<Ended, BootError>>,
{
    // Attempts since the controller last served for a while; 0 at first boot.
    let mut attempt: u32 = 0;
    // The backoff still to sleep after a lost lead.
    let mut delay = None;
    loop {
        // Health answers on both ports until this controller has the lock (D2).
        let waiting = ports
            .wait(shutdown)
            .map_err(|source| ports.listen_error(source))?;
        let connected = take_lock(
            shutdown,
            delay.take(),
            &mut attempt,
            &mut backoff,
            classify,
            &mut connect,
        )
        .await;
        waiting.stop().await;
        let Some(store) = connected? else {
            return Ok(());
        };
        if attempt > 0 {
            tracing::info!(
                epoch = epoch(&store),
                attempts = attempt,
                "catalog reconnected under a new fence epoch; serving again"
            );
        }
        let started = Instant::now();
        let ended = match generation(store, shutdown.child_token()).await {
            // Fenced while the generation started.
            Err(BootError::OwnershipLost(reason)) => Ended::Lost(reason),
            ended => ended?,
        };
        let Ended::Lost(reason) = ended else {
            return Ok(());
        };
        if started.elapsed() >= reconnect::RESET_AFTER {
            backoff.reset();
            attempt = 0;
        }
        attempt = attempt.saturating_add(1);
        reconnect::warn(attempt, reason.into());
        delay = Some(backoff.next_delay());
    }
}

/// Sleeps `delay`, then connects until the lock is this controller's. `None` on shutdown.
async fn take_lock<S, C, CF>(
    shutdown: &CancellationToken,
    delay: Option<Duration>,
    attempt: &mut u32,
    backoff: &mut reconnect::Backoff,
    classify: fn(&BackendError) -> reconnect::Failure,
    connect: &mut C,
) -> Result<Option<S>, BootError>
where
    C: FnMut() -> CF,
    CF: Future<Output = Result<S, BackendError>>,
{
    if let Some(delay) = delay
        && !reconnect::pause(shutdown, delay).await
    {
        return Ok(None);
    }
    // When the last held-lock WARN went out (RG-1).
    let mut held_warned: Option<Instant> = None;
    loop {
        let connected = tokio::select! {
            biased;
            () = shutdown.cancelled() => return Ok(None),
            connected = connect() => connected,
        };
        let pause = match connected {
            Ok(store) => {
                if held_warned.is_some() {
                    tracing::info!("catalog advisory lock taken after waiting for it");
                }
                return Ok(Some(store));
            }
            Err(error) => match classify(&error) {
                reconnect::Failure::Unreachable => {
                    *attempt = attempt.saturating_add(1);
                    reconnect::warn(*attempt, reconnect::Reason::Unreachable);
                    backoff.next_delay()
                }
                reconnect::Failure::LockHeld => {
                    // RG-1: another controller, or a dead session the server
                    // has not dropped yet, holds the lock. Wait as a standby
                    // and warn at most every 30 s.
                    if held_warned.is_none_or(|at| at.elapsed() >= reconnect::LOCK_HELD_WARN_EVERY)
                    {
                        tracing::warn!(
                            "catalog advisory lock is held by another session, another \
                             controller or a dead one; waiting for it and not serving"
                        );
                        held_warned = Some(Instant::now());
                    }
                    reconnect::LOCK_WAIT_POLL
                }
                reconnect::Failure::Permanent => return Err(BootError::Catalog(error)),
            },
        };
        if !reconnect::pause(shutdown, pause).await {
            return Ok(None);
        }
    }
}

/// One serving generation: assemble on an open, locked and fenced catalog,
/// serve until `stop` or a lost lock session, then cancel and join every
/// owned task. Nothing outlives it, so no call is served from its cache once
/// it returns.
async fn serve_generation(
    config: Config,
    usage_export: Option<Arc<dyn UsageExport>>,
    ports: &Ports,
    sql: Arc<SqlJobSpecStore>,
    began: Instant,
    stop: CancellationToken,
) -> Result<Ended, BootError> {
    let mut serving = assemble(
        config,
        stop.clone(),
        Arc::clone(&sql) as Arc<dyn JobSpecStore>,
        Some(Arc::clone(&sql) as Arc<dyn AppliedPlanStore>),
        ports,
    )
    .await?;
    serving.takeover_began = began;
    serving.tables = Some(Arc::clone(&sql) as Arc<dyn stair_catalog::TableCatalog>);
    serving.documents = Some(Arc::clone(&sql) as Arc<dyn stair_catalog::OrgDocuments>);
    serving.deploys = Some(Arc::clone(&sql) as Arc<dyn stair_catalog::Deploys>);
    serving.binding = Some(Arc::clone(&sql) as Arc<dyn stair_catalog::InstanceBinding>);
    serving.records = Some(Arc::clone(&sql) as Arc<dyn stair_catalog::OrgRecords>);
    // `connect_with` took the owner fence; no org call is served yet (PD17).
    let swept = stair_catalog::OrgRecords::sweep_unprovisioned(sql.as_ref())
        .await
        .map_err(|error| match error {
            OrgDocumentError::Fenced => BootError::OwnershipLost(LostReason::Fenced),
            error => BootError::Sweep(error),
        })?;
    if swept > 0 {
        tracing::warn!(swept, "dropped org records that never provisioned");
    }
    let credentials = Credentials::new(
        Arc::clone(&sql) as Arc<dyn CredentialStore>,
        Arc::clone(&serving.sealer),
    );
    if let Some(pg) = serving.config.org_db.as_mut() {
        pg.credentials = Some(credentials.clone());
        pg.lead = Some(lead::Lead::session_lead(Arc::clone(&sql)));
    }
    serving.credential_store = Some(credentials.store);
    serving.access_token_store = Some(Arc::clone(&sql) as Arc<dyn AccessTokenStore>);
    let usage = open_usage(&serving.config.catalog, sql.fence_epoch())
        .await
        .map_err(|error| match error {
            UsageError::Fenced => BootError::OwnershipLost(LostReason::Fenced),
            error => BootError::Usage(error),
        })?;
    if let Some(export) = usage_export {
        export.org_read(Arc::new(usage::OrgReadPool {
            pg: serving.config.org_db.clone(),
            tables: Arc::clone(&sql) as Arc<dyn stair_catalog::TableCatalog>,
        }));
        match export.start(Arc::clone(&usage), sql.fence_epoch()).await {
            Ok(()) => serving.usage_export = Some(export),
            Err(error) => {
                tracing::error!(%error, "usage export did not start; nothing is exported");
            }
        }
    }
    serving.usage = Some(usage);
    serving.lake_wave = LakeWave::live(&sql, &serving.config, Arc::clone(&serving.files));
    // The fence epoch is a counter that starts above zero.
    serving
        .reconcile_loop
        .set_term_seq(sql.fence_epoch().unsigned_abs());
    attach_discovery_from_config(&mut serving.reconcile_loop, &serving.config);
    let ownership = watch_ownership(sql, stop.clone(), serving.lead_lost.clone());
    metrics::leading(true);
    let served = serve(serving).await;
    metrics::leading(false);
    stop.cancel();
    let lost = ownership.await.ok().flatten();
    served?;
    Ok(lost.map_or(Ended::Shutdown, Ended::Lost))
}

/// Cancel `stop` when the catalog owner is lost (C2, D19). The task yields
/// the reason iff ownership was lost, not merely stopped.
fn watch_ownership(
    sql: Arc<SqlJobSpecStore>,
    stop: CancellationToken,
    lead_lost: CancellationToken,
) -> tokio::task::JoinHandle<Option<LostReason>> {
    tokio::spawn(async move {
        tokio::select! {
            biased;
            reason = sql.ownership_lost() => {
                // Before `stop`, so the joins it starts read the shorter limit.
                lead_lost.cancel();
                stop.cancel();
                Some(reason)
            }
            () = stop.cancelled() => None,
        }
    })
}

/// Boot with already-open catalog halves. Tests share one [`SqlJobSpecStore`]
/// as both traits, or inject a fake ledger.
///
/// # Errors
///
/// [`BootError`] if the listener is unavailable.
#[doc(hidden)]
pub async fn run_with_jobs(
    config: Config,
    shutdown: CancellationToken,
    store: Arc<dyn JobSpecStore>,
) -> Result<(), BootError> {
    run_with_store(config, shutdown, store, None, None).await
}

/// Same as [`run_with_jobs`], with an injected
/// [`AppliedPlanStore`] for the durable last-applied plan (P2.17).
///
/// # Errors
///
/// [`BootError`] if the listener is unavailable.
#[doc(hidden)]
pub async fn run_with_store(
    config: Config,
    shutdown: CancellationToken,
    store: Arc<dyn JobSpecStore>,
    applied_plans: Option<Arc<dyn AppliedPlanStore>>,
    catalog: Option<Arc<SqlJobSpecStore>>,
) -> Result<(), BootError> {
    let org = config.org.filter(|_| catalog.is_some());
    let ports = Ports::bind(config.listen, org.map(|org| org.listen)).await?;
    let mut serving = assemble(config, shutdown, store, applied_plans, &ports).await?;
    if let Some(catalog) = catalog {
        serving.documents = Some(Arc::clone(&catalog) as Arc<dyn stair_catalog::OrgDocuments>);
        serving.binding = Some(Arc::clone(&catalog) as Arc<dyn stair_catalog::InstanceBinding>);
        serving.deploys = Some(catalog as Arc<dyn stair_catalog::Deploys>);
    }
    attach_discovery_from_config(&mut serving.reconcile_loop, &serving.config);
    serve(serving).await
}

/// Same as [`run_with_jobs`], with an injected admin for source-binding discovery.
///
/// # Errors
///
/// [`BootError`] if the listener is unavailable.
#[doc(hidden)]
pub async fn run_with_discovery(
    config: Config,
    shutdown: CancellationToken,
    store: Arc<dyn JobSpecStore>,
    provision: Arc<dyn stair_log::LogProvision>,
) -> Result<(), BootError> {
    let ports = Ports::bind(config.listen, None).await?;
    let mut serving = assemble(config, shutdown, store, None, &ports).await?;
    let tick = serving.config.discovery_tick;
    serving.reconcile_loop.enable_discovery(provision, tick);
    serve(serving).await
}

struct Serving {
    config: Config,
    shutdown: CancellationToken,
    registry: Arc<WorkerRegistry>,
    events: WorkerEvents,
    gate: AdmissionGate,
    listener: TcpListener,
    org_listener: Option<TcpListener>,
    /// Cancelled when the lead is lost, before `shutdown` is.
    lead_lost: CancellationToken,
    /// When this controller started to take the lead.
    takeover_began: Instant,
    reconcile_loop: ControllerLoop,
    jobs: Arc<dyn JobSpecStore>,
    tables: Option<Arc<dyn stair_catalog::TableCatalog>>,
    documents: Option<Arc<dyn stair_catalog::OrgDocuments>>,
    /// Set with `documents`; the org service needs both.
    deploys: Option<Arc<dyn stair_catalog::Deploys>>,
    /// Set with `documents`; only a single-org installation reads or writes it.
    binding: Option<Arc<dyn stair_catalog::InstanceBinding>>,
    records: Option<Arc<dyn stair_catalog::OrgRecords>>,
    lake_wave: Option<LakeWave>,
    /// The orgs whose files step succeeded; shared by the apply and the table directory.
    files: Arc<provision::files::FilesReady>,
    identity: Identity,
    sealer: Arc<Sealer>,
    /// `None` when a test injects the job store alone; the credential RPCs then refuse.
    credential_store: Option<Arc<dyn CredentialStore>>,
    /// `None` when a test injects the job store alone; the access-token RPCs then refuse.
    access_token_store: Option<Arc<dyn AccessTokenStore>>,
    org_sets: tokio::sync::watch::Receiver<OrgSets>,
    /// `None` when a test injects the job store alone; the usage RPCs then refuse.
    usage: Option<Arc<dyn UsageStore>>,
    usage_export: Option<Arc<dyn UsageExport>>,
}

async fn assemble(
    config: Config,
    shutdown: CancellationToken,
    store: Arc<dyn JobSpecStore>,
    applied_plans: Option<Arc<dyn AppliedPlanStore>>,
    ports: &Ports,
) -> Result<Serving, BootError> {
    let sealer = Arc::new(Sealer::from_secrets(&config.secrets).map_err(secret_boot_error)?);
    let identity = Identity::from_secrets(&config.secrets).map_err(secret_boot_error)?;
    let registry = Arc::new(WorkerRegistry::new(config.worker_ttl));
    let (events, worker_events) = WorkerEvents::channel();
    let (command_tx, command_rx) = command::mailbox(config.command_mailbox_cap);
    let gate = AdmissionGate::new(Arc::clone(&store), command_tx, config.admission_permits);
    let admission = gate.handle();

    let listener = ports
        .control()
        .map_err(|source| ports.listen_error(source))?;
    let org_listener = ports.org().map_err(|source| ports.listen_error(source))?;

    // Await before `tracing::info!`: field exprs that await make the event's
    // temporaries live across a suspension point, which is not `Send`.
    let namespace_count = store.snapshot().await.namespaces().count();
    tracing::info!(
        listen = %config.listen,
        namespaces = namespace_count,
        "stair-controller serving",
    );

    let planner = RenderingPlanner::new()
        .with_sink_cadence(LoopCadence::new(
            config.sink_commit_interval,
            config.sink_commit_every,
            LoopColdStart::Earliest,
        ))
        .with_batch_tick(config.batch_tick)
        .with_fenced_worker_versions(config.fenced_worker_versions.clone());
    let mut reconcile_loop = ControllerLoop::new(
        Arc::clone(&store),
        Arc::clone(&registry),
        Box::new(planner),
        command_rx,
        worker_events,
        config.reconcile_tick,
        admission,
    );
    reconcile_loop.set_fenced_worker_versions(config.fenced_worker_versions.clone());
    if let Some(applied_plans) = applied_plans {
        reconcile_loop.enable_applied_plans(applied_plans);
    }
    let (org_set_writer, org_sets) = OrgSetWriter::channel();
    reconcile_loop.enable_org_sets(org_set_writer);
    if config.sinks.is_none() {
        reconcile_loop.park_egress();
    }
    Ok(Serving {
        config,
        shutdown,
        registry,
        events,
        gate,
        listener,
        org_listener,
        lead_lost: CancellationToken::new(),
        takeover_began: Instant::now(),
        reconcile_loop,
        jobs: store,
        tables: None,
        documents: None,
        deploys: None,
        binding: None,
        records: None,
        lake_wave: None,
        files: Arc::default(),
        identity,
        sealer,
        credential_store: None,
        access_token_store: None,
        org_sets,
        usage: None,
        usage_export: None,
    })
}

fn secret_boot_error(err: impl std::error::Error) -> BootError {
    BootError::Secret(err.to_string())
}

#[cfg(not(feature = "kafka"))]
fn attach_discovery_from_config(_: &mut ControllerLoop, _: &Config) {
    tracing::info!("this build has no Kafka; source-binding discovery is off");
}

#[cfg(feature = "kafka")]
fn attach_discovery_from_config(reconcile_loop: &mut ControllerLoop, config: &Config) {
    match (config.kafka.is_some(), config.discovery_enabled) {
        (true, true) => {
            let secrets = SecretSource::from_env();
            match KafkaConfig::from_env(&secrets)
                .and_then(|cfg| KafkaProvision::connect(&cfg, config.lake.kafka_profile))
            {
                Ok(provision) => {
                    reconcile_loop.enable_discovery(Arc::new(provision), config.discovery_tick);
                }
                Err(err) => tracing::warn!(
                    error = %err,
                    "kafka provision unavailable; source-binding discovery is off"
                ),
            }
        }
        (false, _) => {
            tracing::warn!("STAIR_KAFKA_BOOTSTRAP_SERVERS unset; source-binding discovery is off");
        }
        (true, false) => {}
    }
}

async fn serve(mut serving: Serving) -> Result<(), BootError> {
    let documents = serving.documents.clone();
    let records_for_serving = serving.records.clone();
    let binding = serving.binding.take();
    let over_limit = Arc::new(AtomicBool::new(false));
    // Before the org server serves (P13.7 A4-D6). Over-limit stops no other task below.
    if let Some(binding) = &binding {
        serving
            .config
            .tenancy
            .settle_at_boot(binding.as_ref(), &over_limit)
            .await
            .map_err(|error| match error {
                OrgDocumentError::Fenced => BootError::OwnershipLost(LostReason::Fenced),
                error => BootError::Binding(error),
            })?;
    }
    let org = attach_org(
        serving
            .org_listener
            .take()
            .map(|listener| (listener, serving.identity.for_org())),
        Some(Arc::clone(&serving.jobs)),
        serving.gate.clone(),
        serving.documents.take().zip(serving.deploys.take()),
        serving.records.take(),
        serving.config.tenancy,
        binding.clone(),
        Arc::clone(&over_limit),
        serving.lake_wave.take(),
        serving.takeover_began,
        &serving.shutdown,
    )
    .await;
    let (org, running) = org.unzip();
    if org.is_none() {
        org::log_takeover(serving.takeover_began, 0);
    }
    let Serving {
        config,
        shutdown,
        registry,
        events,
        gate,
        listener,
        org_listener: _,
        lead_lost,
        takeover_began: _,
        reconcile_loop,
        jobs,
        tables,
        documents: _,
        deploys: _,
        binding: _,
        records: _,
        lake_wave: _,
        files,
        identity,
        sealer,
        credential_store,
        access_token_store,
        org_sets,
        usage,
        usage_export,
    } = serving;

    let jobs_for_serving = Arc::clone(&jobs);
    let records_for_runtime_key = records_for_serving.clone();
    // A generation that opened the usage store holds every catalog half.
    let usage_stores = match (
        usage.clone(),
        records_for_serving.clone(),
        documents.clone(),
        tables.clone(),
    ) {
        (Some(usage), Some(records), Some(documents), Some(tables)) => Some(usage::Stores {
            usage,
            records,
            documents,
            tables,
            jobs: Arc::clone(&jobs),
            org_db: config.org_db.clone(),
            files: config.files,
            export: usage_export,
        }),
        _ => None,
    };
    let cdc = config
        .org_db
        .clone()
        .zip(documents.clone())
        .map(|(pg, documents)| {
            spawn_cdc(
                cdc::Live::reconciler(
                    documents,
                    gate.clone(),
                    Arc::clone(&jobs),
                    pg,
                    config.sinks.clone(),
                ),
                config.reconcile_tick,
                &shutdown,
            )
        });
    // E3 of P13.13: without the public address no project's login may sign in.
    let logins_close = config
        .org_db
        .clone()
        .filter(|_| config.database_login_address.is_none())
        .map(|pg| spawn_login_close(pg, &shutdown));
    let files_boot = match config.org_db.clone() {
        Some(pg) if config.files => Some(spawn_files_boot(
            pg,
            Arc::clone(&jobs),
            Arc::clone(&files),
            &shutdown,
        )),
        _ => None,
    };
    let reconcile = reconcile_loop.spawn(&shutdown);
    let sweeper = registry::spawn_ttl_sweeper(
        Arc::clone(&registry),
        events.clone(),
        config.heartbeat_interval,
        &shutdown,
    );
    let usage_jobs = usage_stores
        .map(|stores| usage::start(stores, Arc::clone(&registry), org_sets.clone(), &shutdown));
    let credentials = credential_store.map(|store| {
        CredentialService::new(
            store,
            sealer,
            Arc::clone(&registry),
            org_sets,
            records_for_runtime_key,
        )
    });
    let mut service = StairControlService::new(
        Arc::clone(&registry),
        events,
        config.heartbeat_interval,
        gate,
    )
    .with_lake_engine(config.lake_engine)
    .with_files(config.files)
    .with_tenancy(config.tenancy, binding, over_limit);
    if let Some(credentials) = credentials {
        service = service.with_credentials(credentials);
    }
    if let Some(store) = access_token_store {
        service = service.with_access_tokens(AccessTokenService::new(store));
    }
    let mut usage_tasks = None;
    if let Some((usage_service, tasks)) = usage_jobs {
        service = service.with_usage(usage_service);
        usage_tasks = Some(tasks);
    }
    if let Some(catalog) = tables {
        let mut reads = table::TableReads::new(
            catalog,
            Some(Arc::new(table::PlanServing::new(
                Arc::clone(&jobs_for_serving),
                records_for_serving,
            )) as Arc<dyn table::TableServing>),
            config.deployment,
        );
        if config.files {
            reads = reads.with_files(files);
        }
        reads = reads.with_run_log(Arc::clone(&jobs_for_serving), documents, config.lake_engine);
        service = service.with_tables(reads);
    }
    let server = spawn_control_server(listener, service, identity, &shutdown).await;

    shutdown.cancelled().await;

    // One limit over every join below (D12). `None` waits for as long as they take.
    let limit = if lead_lost.is_cancelled() {
        Some(LOST_LEAD_STOP_WAIT)
    } else {
        config.stop_wait
    };
    let deadline = limit.map(|limit| Instant::now() + limit);

    // Stop the org and control servers before the loop so handlers cannot enqueue
    // after it is gone.
    for task in org
        .into_iter()
        .chain(cdc)
        .chain(files_boot)
        .chain(logins_close)
        .chain([server, sweeper, reconcile])
        .chain(usage_tasks.into_iter().flatten())
    {
        join_by(task, deadline).await;
    }
    // A deploy outlives its caller and the org server; it holds the catalog store.
    if let Some(running) = running {
        running.join_by(deadline).await;
    }
    // After the control server: no handler writes once the pool is closed.
    if let Some(usage) = usage {
        match deadline {
            Some(deadline) => {
                if tokio::time::timeout_at(deadline, usage.close())
                    .await
                    .is_err()
                {
                    tracing::warn!("usage store did not close in time");
                }
            }
            None => usage.close().await,
        }
    }

    Ok(())
}

/// Waits for a task that was told to stop, and aborts it at `deadline`.
async fn join_by(task: ServiceTask, deadline: Option<Instant>) {
    let name = task.name().to_owned();
    let Some(deadline) = deadline else {
        if let Err(err) = task.shutdown().await {
            tracing::error!(
                task = name,
                error = &err as &dyn std::error::Error,
                "task did not shut down cleanly",
            );
        }
        return;
    };
    let left = deadline.saturating_duration_since(Instant::now());
    let outcome = task.shutdown_within(left).await;
    if outcome != StopOutcome::Joined {
        tracing::warn!(task = name, ?outcome, "task did not shut down in time");
    }
}

/// [`login::close_every_login`], once. Boot never waits on it.
fn spawn_login_close(pg: config::OrgDbAdmin, parent: &CancellationToken) -> ServiceTask {
    ServiceTask::spawn_child(LOGIN_CLOSE_TASK, parent, move |token| async move {
        tokio::select! {
            () = token.cancelled() => {}
            () = login::close_every_login(&pg) => {}
        }
    })
}

/// The files step for every provisioned org, one at a time, after the servers start. Boot never
/// waits on it; an unreachable org database is skipped and stays not ready (Phase 15 § 4.6).
fn spawn_files_boot(
    pg: config::OrgDbAdmin,
    jobs: Arc<dyn JobSpecStore>,
    ready: Arc<provision::files::FilesReady>,
    parent: &CancellationToken,
) -> ServiceTask {
    ServiceTask::spawn_child(FILES_TASK, parent, move |token| async move {
        let orgs = jobs
            .snapshot()
            .await
            .namespaces()
            .filter_map(|(ns, doc)| match ns {
                stair_catalog::Namespace::Org(org)
                    if doc
                        .pipelines
                        .values()
                        .any(|p| p.kind == stair_catalog::PipelineKind::Provision) =>
                {
                    Some(org.clone())
                }
                _ => None,
            })
            .collect();
        tokio::select! {
            () = token.cancelled() => {}
            () = provision::files::ensure_files_for_existing_orgs(pg, orgs, ready, FILES_BOOT_PER_ORG) => {}
        }
    })
}

/// The CDC reconciler, one tick per org that holds a `Cdc` spec, every reconcile period (P12.38
/// § 4.4). An org whose `settings.cdc` is off has its leftover spec, slot and publication taken away by the same tick.
fn spawn_cdc(
    reconciler: cdc::CdcReconciler,
    period: std::time::Duration,
    parent: &CancellationToken,
) -> ServiceTask {
    ServiceTask::spawn_child(CDC_TASK, parent, move |token| async move {
        let mut tick = tokio::time::interval(period);
        loop {
            tokio::select! {
                () = token.cancelled() => break,
                _ = tick.tick() => {}
            }
            for org in reconciler.orgs().await {
                if let Err(failure) = reconciler.tick(&org).await {
                    tracing::warn!(org = org.as_str(), failure = %failure_text(&failure), "cdc tick failed");
                }
            }
        }
    })
}

/// A failure's words, without the server's own wording.
fn failure_text(failure: &provision::OrgFailure) -> String {
    match failure {
        provision::OrgFailure::Permanent { object, reason } => format!("{reason}: {object}"),
        provision::OrgFailure::Transient(error) => error.redacted_message().to_owned(),
        other => format!("{other:?}"),
    }
}

/// Serve `StairOrg` and health, and finish cut deploys beside them (P13.11 D15), when both
/// the listener and the `JobSpecStore` handle are present (P7.11 D1). The second value owns
/// the handler tasks. The gate is the control service's, not a second `AdmissionGate::new`.
/// Every `StairOrg` call passes the Table API bootstrap token check (P13.7 ticket 12a):
/// the org service is never served unauthenticated. Health alone needs no token.
#[allow(clippy::too_many_arguments)]
async fn attach_org(
    org_config: Option<(TcpListener, OrgIdentity)>,
    jobs: Option<Arc<dyn JobSpecStore>>,
    gate: AdmissionGate,
    catalog: Option<(
        Arc<dyn stair_catalog::OrgDocuments>,
        Arc<dyn stair_catalog::Deploys>,
    )>,
    records: Option<Arc<dyn stair_catalog::OrgRecords>>,
    tenancy: Tenancy,
    binding: Option<Arc<dyn stair_catalog::InstanceBinding>>,
    over_limit: Arc<AtomicBool>,
    lake_wave: Option<LakeWave>,
    takeover_began: Instant,
    shutdown: &CancellationToken,
) -> Option<(ServiceTask, Running)> {
    let (listener, identity) = org_config?;
    let (documents, deploys) = catalog?;
    let jobs = jobs?;
    if let Ok(listen) = listener.local_addr() {
        tracing::info!(%listen, "stair-org serving");
    }

    let mut service = StairOrgService::new(gate, jobs, documents, deploys)
        .with_ownership(shutdown.clone())
        .with_tenancy(tenancy, binding)
        .with_over_limit(over_limit);
    if let Some(lake_wave) = lake_wave {
        service = service.with_lake_wave(lake_wave);
    }
    if let Some(records) = records {
        service = service.with_records(records);
    }
    let running = service.running();
    let health = ports::health(ServingStatus::Serving).await;
    let task = ServiceTask::spawn_child(ORG_SERVER_TASK, shutdown, move |token| async move {
        let cut_deploys = org::finish_cut_deploys(service.clone(), takeover_began, token.clone());
        let server = Server::builder()
            .add_service(health)
            .add_service(InterceptedService::new(service.into_server(), identity))
            .serve_with_incoming_shutdown(
                TcpIncoming::from(listener).with_nodelay(Some(true)),
                token.cancelled_owned(),
            );
        let (served, ()) = tokio::join!(server, cut_deploys);

        if let Err(err) = served {
            tracing::error!(
                error = &err as &dyn std::error::Error,
                "org server stopped with an error",
            );
        }
    });
    Some((task, running))
}

/// Serve `StairControl` + health on a bound listener; marks `SERVING` first.
async fn spawn_control_server(
    listener: TcpListener,
    service: StairControlService,
    identity: Identity,
    parent: &CancellationToken,
) -> ServiceTask {
    let health = ports::health(ServingStatus::Serving).await;

    ServiceTask::spawn_child(CONTROL_SERVER_TASK, parent, move |token| async move {
        let served = Server::builder()
            .add_service(health)
            .add_service(InterceptedService::new(service.into_server(), identity))
            .serve_with_incoming_shutdown(
                TcpIncoming::from(listener).with_nodelay(Some(true)),
                token.cancelled_owned(),
            )
            .await;

        if let Err(err) = served {
            tracing::error!(
                error = &err as &dyn std::error::Error,
                "control server stopped with an error",
            );
        }
    })
}

/// Reconnect policy for a lost or unreachable catalog (R2, C3).
mod reconnect {
    use std::time::Duration;

    use rand::{Rng, SeedableRng, rngs::SmallRng};
    use stair_rt::CancellationToken;

    /// The first backoff ceiling.
    pub(crate) const FIRST: Duration = Duration::from_millis(100);
    /// The backoff ceiling never grows past this.
    pub(crate) const CAP: Duration = Duration::from_secs(5);
    /// Serving this long resets the backoff and the attempt count.
    pub(crate) const RESET_AFTER: Duration = Duration::from_secs(10);
    /// How often a controller that found the lock held tries it again (RG-1).
    pub(crate) const LOCK_WAIT_POLL: Duration = Duration::from_secs(1);
    /// At most one held-lock WARN per this long (RG-1).
    pub(crate) const LOCK_HELD_WARN_EVERY: Duration = Duration::from_secs(30);

    /// What a failed connect means for the loop.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum Failure {
        /// Connect again with backoff.
        Unreachable,
        /// Another session holds the lock: wait for it (RG-1).
        LockHeld,
        /// Retrying cannot fix it: `run` returns the error.
        Permanent,
    }

    pub(crate) fn classify(error: &super::BackendError) -> Failure {
        if super::SqlJobSpecStore::is_lock_held(error) {
            Failure::LockHeld
        } else if super::SqlJobSpecStore::is_unreachable(error) {
            Failure::Unreachable
        } else {
            Failure::Permanent
        }
    }

    /// Why the controller is connecting again.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum Reason {
        /// The catalog could not be reached (refused, reset, timed out,
        /// shutting down).
        Unreachable,
        /// The catalog lock session died while serving.
        LockSessionLost,
        /// A newer owner took the fence.
        Fenced,
    }

    impl From<super::LostReason> for Reason {
        fn from(lost: super::LostReason) -> Self {
            match lost {
                super::LostReason::LockSession => Self::LockSessionLost,
                super::LostReason::Fenced => Self::Fenced,
            }
        }
    }

    impl Reason {
        fn as_str(self) -> &'static str {
            match self {
                Self::Unreachable => "catalog unreachable",
                Self::LockSessionLost => "catalog lock session lost",
                Self::Fenced => "catalog fenced by a newer owner",
            }
        }
    }

    /// One WARN per attempt, with the reason and the attempt number and
    /// nothing from the catalog URL or the error text.
    pub(crate) fn warn(attempt: u32, reason: Reason) {
        tracing::warn!(
            attempt,
            reason = reason.as_str(),
            "catalog lead lost or unreachable; not serving, connecting again"
        );
    }

    /// Sleep `delay` unless `shutdown` comes first. `false` on shutdown.
    pub(crate) async fn pause(shutdown: &CancellationToken, delay: Duration) -> bool {
        tokio::select! {
            biased;
            () = shutdown.cancelled() => false,
            () = tokio::time::sleep(delay) => true,
        }
    }

    /// Exponential backoff with full jitter: the ceiling starts at [`FIRST`]
    /// and doubles to [`CAP`]; each delay is uniform in `0..=ceiling`, so
    /// controllers that lost the same database do not retry in lockstep.
    pub(crate) struct Backoff {
        ceiling: Duration,
        rng: SmallRng,
    }

    impl Backoff {
        pub(crate) fn new() -> Self {
            Self::seeded(rand::rng().random())
        }

        pub(crate) fn seeded(seed: u64) -> Self {
            Self {
                ceiling: FIRST,
                rng: SmallRng::seed_from_u64(seed),
            }
        }

        /// The ceiling the next delay is drawn under.
        #[cfg(test)]
        pub(crate) fn ceiling(&self) -> Duration {
            self.ceiling
        }

        /// The next delay; doubles the ceiling for the one after.
        pub(crate) fn next_delay(&mut self) -> Duration {
            let delay = self.ceiling.mul_f64(self.rng.random_range(0.0..=1.0));
            self.ceiling = (self.ceiling * 2).min(CAP);
            delay
        }

        /// Back to [`FIRST`] after a healthy spell.
        pub(crate) fn reset(&mut self) {
            self.ceiling = FIRST;
        }
    }
}

#[cfg(test)]
mod boot_tests {
    use stair_catalog::CatalogStoreBackend;

    use stair_bridge::{CONTROL_TOKEN_TABLE_API, CONTROL_TOKEN_WORKER};

    use super::*;

    const KEY: &str = "WUVMTE9XIFNVQk1BUklORVlFTExPVyBTVUJNQVJJTkU=";

    /// Boots the builder with a secrets directory holding exactly `files`.
    async fn boot(tag: &str, files: &[(&str, &str)]) -> Result<(), BootError> {
        let dir = std::env::temp_dir().join(format!("stair-boot-{}-{tag}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("dir");
        for (name, value) in files {
            std::fs::write(dir.join(name), value).expect("secret file");
        }
        let store: Arc<dyn JobSpecStore> = Arc::new(
            SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
                .await
                .expect("an in-memory catalog always connects"),
        );
        let mut config = Config::new(
            CatalogStoreBackend::Mem,
            "127.0.0.1:0".parse().expect("addr"),
        );
        config.secrets = SecretSource::with_root(&dir);
        let ports = Ports::bind(config.listen, None).await.expect("ports");
        let booted = assemble(config, CancellationToken::new(), store, None, &ports).await;
        let _ = std::fs::remove_dir_all(&dir);
        booted.map(drop)
    }

    fn refused_by(result: Result<(), BootError>, secret: &str) {
        let error = result.expect_err("boot refuses");
        assert!(matches!(error, BootError::Secret(_)), "{error:?}");
        assert!(error.to_string().contains(secret), "{error}");
    }

    #[tokio::test]
    async fn boot_secrets_a_missing_or_malformed_key_fails_boot_naming_it() {
        let tokens = [(CONTROL_TOKEN_WORKER, "w"), (CONTROL_TOKEN_TABLE_API, "t")];
        let with = |key: &'static str| [tokens[0], tokens[1], ("credential-key", key)];

        refused_by(boot("nokey", &tokens).await, "credential-key");
        refused_by(boot("badkey", &with("not a key")).await, "credential-key");
        refused_by(boot("shortkey", &with("c2hvcnQ=")).await, "credential-key");
        assert!(boot("goodkey", &with(KEY)).await.is_ok());
    }

    #[tokio::test]
    async fn boot_secrets_a_missing_control_token_fails_boot_naming_it() {
        let key = ("credential-key", KEY);

        refused_by(
            boot("noworker", &[key, (CONTROL_TOKEN_TABLE_API, "t")]).await,
            CONTROL_TOKEN_WORKER,
        );
        refused_by(
            boot("noapi", &[key, (CONTROL_TOKEN_WORKER, "w")]).await,
            CONTROL_TOKEN_TABLE_API,
        );
        assert!(
            boot(
                "all",
                &[
                    key,
                    (CONTROL_TOKEN_WORKER, "w"),
                    (CONTROL_TOKEN_TABLE_API, "t")
                ],
            )
            .await
            .is_ok()
        );
    }
}

#[cfg(test)]
mod reconnect_tests {
    //! Resilience R2 rows RV9, RV10, RV12 and RV13 on the reconnect loop.
    //! The live rows RV6, RV7, RV8 and RV11 are in `tests/reconnect.rs`.

    use std::sync::Mutex;
    use std::time::Duration;

    use stair_catalog::{CatalogStoreBackend, CatalogUrl, Hold, StoreError, StoreOptions};
    use tokio::sync::{Notify, oneshot};
    use tokio::time::Instant;

    use super::reconnect::{self, Backoff, CAP, FIRST};
    use super::*;

    async fn loopback_ports() -> Ports {
        let any = "127.0.0.1:0".parse().expect("addr");
        Ports::bind(any, Some(any)).await.expect("ports")
    }

    fn refused() -> BackendError {
        // The message is the kind of text a careless caller might log.
        BackendError::from_source(
            "postgres://catalog_user:hunter2@db.internal/catalog unreachable",
            io::Error::from(io::ErrorKind::ConnectionRefused),
        )
    }

    #[test]
    fn reconnect_backoff_doubles_from_100ms_to_a_5s_cap_with_full_jitter() {
        let mut backoff = Backoff::seeded(7);
        let mut ceilings = Vec::new();
        let mut delays = Vec::new();
        for _ in 0..10 {
            ceilings.push(backoff.ceiling());
            delays.push(backoff.next_delay());
        }
        let ms: Vec<u128> = ceilings.iter().map(Duration::as_millis).collect();
        assert_eq!(ms, [100, 200, 400, 800, 1600, 3200, 5000, 5000, 5000, 5000]);
        for (delay, ceiling) in delays.iter().zip(&ceilings) {
            assert!(delay <= ceiling, "{delay:?} over {ceiling:?}");
        }
        assert!(
            delays.iter().zip(&ceilings).any(|(d, c)| d < c),
            "no jitter: {delays:?}"
        );

        // Two controllers do not retry in lockstep.
        let mut other = Backoff::seeded(8);
        let theirs: Vec<Duration> = (0..10).map(|_| other.next_delay()).collect();
        assert_ne!(delays, theirs);

        backoff.reset();
        assert_eq!(backoff.ceiling(), FIRST);
    }

    /// RV12: a catalog down for 60 s is retried with growing, jittered,
    /// capped pauses, and the controller serves once it is back.
    #[tokio::test(start_paused = true)]
    async fn reconnect_retries_a_catalog_down_for_60s_then_serves() {
        let shutdown = CancellationToken::new();
        let start = Instant::now();
        let attempts = Mutex::new(Vec::new());
        let served = Mutex::new(0);
        let ports = loopback_ports().await;
        let result = run_generations(
            &shutdown,
            &ports,
            Backoff::seeded(1),
            reconnect::classify,
            || {
                attempts.lock().expect("lock").push(start.elapsed());
                let up = start.elapsed() >= Duration::from_secs(60);
                async move { if up { Ok(()) } else { Err(refused()) } }
            },
            |()| 1,
            |(), _stop| {
                *served.lock().expect("lock") += 1;
                let shutdown = shutdown.clone();
                async move {
                    shutdown.cancel();
                    Ok(Ended::Shutdown)
                }
            },
        )
        .await;
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(*served.lock().expect("lock"), 1);

        let attempts = attempts.lock().expect("lock");
        let gaps: Vec<Duration> = attempts.windows(2).map(|w| w[1] - w[0]).collect();
        assert!(gaps.iter().all(|g| *g <= CAP), "{gaps:?}");
        assert!(gaps.len() >= 12, "only {} retries in 60 s", gaps.len());
        let last = *attempts.last().expect("attempts");
        assert!(
            last <= Duration::from_secs(60) + CAP,
            "served {last:?} after start"
        );
        // The early pauses grow, under the doubling ceilings.
        for (i, gap) in gaps.iter().take(6).enumerate() {
            assert!(*gap <= FIRST * 2u32.pow(u32::try_from(i).expect("small")));
        }
        assert!(gaps.windows(2).any(|w| w[0] != w[1]), "no jitter: {gaps:?}");
    }

    /// RV12: ten seconds of serving resets the attempt count and the backoff;
    /// a shorter spell does not.
    #[tokio::test(start_paused = true)]
    async fn reconnect_resets_after_10s_of_serving() {
        let shutdown = CancellationToken::new();
        let events = Arc::new(Mutex::new(Vec::new()));
        let _log =
            tracing::dispatcher::set_default(&tracing::Dispatch::new(Capture(Arc::clone(&events))));
        let spells = Mutex::new(vec![
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_secs(11),
            Duration::from_secs(1),
        ]);
        let ended_at = Mutex::new(None::<Instant>);
        let gaps = Mutex::new(Vec::new());
        let ports = loopback_ports().await;
        let result = run_generations(
            &shutdown,
            &ports,
            Backoff::seeded(3),
            reconnect::classify,
            || {
                if let Some(at) = ended_at.lock().expect("lock").take() {
                    gaps.lock().expect("lock").push(at.elapsed());
                }
                async { Ok(()) }
            },
            |()| 1,
            |(), _stop| {
                let spell = spells.lock().expect("lock").pop();
                let shutdown = shutdown.clone();
                let ended_at = &ended_at;
                async move {
                    let Some(spell) = spell else {
                        shutdown.cancel();
                        return Ok(Ended::Shutdown);
                    };
                    tokio::time::sleep(spell).await;
                    *ended_at.lock().expect("lock") = Some(Instant::now());
                    Ok(Ended::Lost(LostReason::LockSession))
                }
            },
        )
        .await;
        assert!(result.is_ok(), "{result:?}");

        // Spells pop from the end: 1 s, 11 s, 1 s, 1 s.
        let attempts: Vec<String> = events
            .lock()
            .expect("lock")
            .iter()
            .filter(|(level, _)| *level == tracing::Level::WARN)
            .map(|(_, line)| line.clone())
            .collect();
        let numbers: Vec<&str> = attempts
            .iter()
            .map(|line| {
                line.split(" attempt=")
                    .nth(1)
                    .and_then(|rest| rest.split(' ').next())
                    .expect("attempt field")
            })
            .collect();
        assert_eq!(numbers, ["1", "1", "2", "3"], "{attempts:?}");
        let gaps = gaps.lock().expect("lock");
        assert!(gaps[1] <= FIRST, "backoff not reset after 11 s: {gaps:?}");
    }

    /// RV13: exactly one WARN per attempt, with the reason and the attempt
    /// number, one INFO with the new epoch per reconnect, and no URL, user or
    /// password.
    #[tokio::test(start_paused = true)]
    async fn reconnect_logs_one_warn_per_attempt_and_no_secret() {
        let shutdown = CancellationToken::new();
        let events = Arc::new(Mutex::new(Vec::new()));
        let _log =
            tracing::dispatcher::set_default(&tracing::Dispatch::new(Capture(Arc::clone(&events))));
        let failures = Mutex::new(3);
        let generations = Mutex::new(0);
        let ports = loopback_ports().await;
        let result = run_generations(
            &shutdown,
            &ports,
            Backoff::seeded(5),
            reconnect::classify,
            || {
                let mut left = failures.lock().expect("lock");
                let fail = *left > 0;
                if fail {
                    *left -= 1;
                }
                async move { if fail { Err(refused()) } else { Ok(()) } }
            },
            |()| 42,
            |(), _stop| {
                let mut n = generations.lock().expect("lock");
                *n += 1;
                let first = *n == 1;
                let shutdown = shutdown.clone();
                async move {
                    if first {
                        Ok(Ended::Lost(LostReason::LockSession))
                    } else {
                        shutdown.cancel();
                        Ok(Ended::Shutdown)
                    }
                }
            },
        )
        .await;
        assert!(result.is_ok(), "{result:?}");

        let events = events.lock().expect("lock");
        let warns: Vec<&String> = events
            .iter()
            .filter(|(level, _)| *level == tracing::Level::WARN)
            .map(|(_, line)| line)
            .collect();
        assert_eq!(warns.len(), 4, "{events:?}");
        for (i, line) in warns.iter().enumerate() {
            assert!(line.contains(&format!(" attempt={}", i + 1)), "{line}");
        }
        for line in &warns[..3] {
            assert!(line.contains("reason=\"catalog unreachable\""), "{line}");
        }
        assert!(
            warns[3].contains("reason=\"catalog lock session lost\""),
            "{}",
            warns[3]
        );
        let infos: Vec<&String> = events
            .iter()
            .filter(|(level, line)| *level == tracing::Level::INFO && line.contains("epoch="))
            .map(|(_, line)| line)
            .collect();
        // One INFO for each reconnect: after the outage and after the lost
        // session.
        assert_eq!(infos.len(), 2, "{events:?}");
        for line in &infos {
            assert!(line.contains("epoch=42"), "{line}");
        }
        for (_, line) in events.iter() {
            for secret in ["hunter2", "catalog_user", "postgres://", "db.internal"] {
                assert!(!line.contains(secret), "{secret} in {line}");
            }
        }
    }

    /// RV11 at the loop: a held lock is waited for, polled every second,
    /// warned about at most every 30 s, and never served while held.
    #[tokio::test(start_paused = true)]
    async fn reconnect_waits_for_a_held_lock_and_warns_every_30s() {
        let shutdown = CancellationToken::new();
        let events = Arc::new(Mutex::new(Vec::new()));
        let _log =
            tracing::dispatcher::set_default(&tracing::Dispatch::new(Capture(Arc::clone(&events))));
        let start = Instant::now();
        let tries = Mutex::new(0u32);
        let served_at = Mutex::new(None);
        let ports = loopback_ports().await;
        let result = run_generations(
            &shutdown,
            &ports,
            Backoff::seeded(15),
            |_| reconnect::Failure::LockHeld,
            || {
                *tries.lock().expect("lock") += 1;
                let free = start.elapsed() >= Duration::from_secs(65);
                async move {
                    if free {
                        Ok(())
                    } else {
                        Err(BackendError::new("catalog advisory lock already held"))
                    }
                }
            },
            |()| 1,
            |(), _stop| {
                *served_at.lock().expect("lock") = Some(start.elapsed());
                let shutdown = shutdown.clone();
                async move {
                    shutdown.cancel();
                    Ok(Ended::Shutdown)
                }
            },
        )
        .await;
        assert!(result.is_ok(), "{result:?}");
        let served = served_at.lock().expect("lock").expect("served once free");
        assert!(
            served >= Duration::from_secs(65),
            "served at {served:?} while held"
        );
        assert!(served <= Duration::from_secs(66), "served at {served:?}");
        assert_eq!(*tries.lock().expect("lock"), 66);

        let events = events.lock().expect("lock");
        let held = events
            .iter()
            .filter(|(level, line)| *level == tracing::Level::WARN && line.contains("is held"))
            .count();
        assert_eq!(held, 3, "one WARN at 0, 30 and 60 s: {events:?}");
        let taken = events
            .iter()
            .filter(|(level, line)| {
                *level == tracing::Level::INFO && line.contains("taken after waiting")
            })
            .count();
        assert_eq!(taken, 1, "{events:?}");
        // A wait is not an outage: no reconnect attempt is counted.
        assert!(
            !events.iter().any(|(_, line)| line.contains(" attempt=")),
            "{events:?}"
        );
    }

    /// Configuration and other errors that retrying cannot fix end `run` at
    /// once; unreachable ones are classified as such.
    #[tokio::test]
    async fn reconnect_does_not_retry_a_permanent_catalog_error() {
        assert!(SqlJobSpecStore::is_unreachable(&refused()));
        for kind in [
            io::ErrorKind::ConnectionReset,
            io::ErrorKind::TimedOut,
            io::ErrorKind::ConnectionAborted,
        ] {
            let error = BackendError::from_source("x", io::Error::from(kind));
            assert!(SqlJobSpecStore::is_unreachable(&error), "{kind:?}");
        }
        let permanent = BackendError::new("failed to run catalog migrations");
        assert!(!SqlJobSpecStore::is_unreachable(&permanent));

        let shutdown = CancellationToken::new();
        let calls = Mutex::new(0);
        let ports = loopback_ports().await;
        let result = run_generations(
            &shutdown,
            &ports,
            Backoff::seeded(9),
            reconnect::classify,
            || {
                *calls.lock().expect("lock") += 1;
                async { Err::<(), _>(BackendError::new("failed to run catalog migrations")) }
            },
            |()| 1,
            |(), _stop| async { Ok(Ended::Shutdown) },
        )
        .await;
        assert!(matches!(result, Err(BootError::Catalog(_))), "{result:?}");
        assert_eq!(*calls.lock().expect("lock"), 1);
    }

    struct TempCatalog(std::path::PathBuf);

    impl TempCatalog {
        fn new(tag: &str) -> Self {
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos();
            Self(std::env::temp_dir().join(format!(
                "stair_reconnect_{tag}_{}_{nanos}.db",
                std::process::id()
            )))
        }

        async fn connect(&self) -> Result<Arc<SqlJobSpecStore>, BackendError> {
            let url =
                CatalogUrl::parse(&format!("sqlite://{}", self.0.display())).expect("sqlite url");
            SqlJobSpecStore::connect_with(CatalogStoreBackend::Sql { url }, StoreOptions::default())
                .await
                .map(Arc::new)
        }
    }

    impl Drop for TempCatalog {
        fn drop(&mut self) {
            for suffix in ["", "-wal", "-shm"] {
                let _ = std::fs::remove_file(format!("{}{suffix}", self.0.display()));
            }
        }
    }

    /// The real generation's ownership wait, without the servers.
    async fn until_lost(sql: Arc<SqlJobSpecStore>, stop: CancellationToken) -> Ended {
        tokio::select! {
            reason = sql.ownership_lost() => Ended::Lost(reason),
            () = stop.cancelled() => Ended::Shutdown,
        }
    }

    /// RV10 as P13.11 D2 amends it: another store takes the fence while the
    /// controller serves. Its next transition is `Fenced`, and the loop leads
    /// again instead of ending.
    #[tokio::test]
    async fn p1311_a_fenced_controller_leads_again() {
        let db = TempCatalog::new("fenced");
        let shutdown = CancellationToken::new();
        let stores = Mutex::new(Vec::new());
        let connected = Notify::new();
        let ports = loopback_ports().await;
        let run = run_generations(
            &shutdown,
            &ports,
            Backoff::seeded(11),
            reconnect::classify,
            || async {
                let store = db.connect().await?;
                stores.lock().expect("lock").push(Arc::clone(&store));
                Ok(store)
            },
            |sql| sql.fence_epoch(),
            |sql, stop| {
                connected.notify_one();
                async move { Ok(until_lost(sql, stop).await) }
            },
        );
        let fence = async {
            connected.notified().await;
            let first = Arc::clone(&stores.lock().expect("lock")[0]);
            let newer = db.connect().await.expect("a second owner takes the fence");
            let fenced = first.probe(Box::pin(async { true })).await;
            assert!(matches!(fenced, Err(StoreError::Fenced)), "{fenced:?}");
            connected.notified().await;
            let epochs: Vec<i64> = stores
                .lock()
                .expect("lock")
                .iter()
                .map(|s| s.fence_epoch())
                .collect();
            shutdown.cancel();
            (newer.fence_epoch(), epochs)
        };
        let (result, (newer, epochs)) = tokio::join!(run, fence);
        assert!(result.is_ok(), "{result:?}");
        assert!(epochs.len() == 2 && epochs[1] > newer, "{epochs:?} {newer}");
    }

    /// V24: fenced between `connect_with` and serving, at the start sweep. The
    /// generation reports a lost lead and the loop takes it again.
    #[tokio::test]
    async fn p1311_a_controller_fenced_before_it_serves_leads_again() {
        let db = TempCatalog::new("fenced-start");
        let dir = std::env::temp_dir().join(format!("stair-fenced-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        for (name, value) in [
            (
                "credential-key",
                "WUVMTE9XIFNVQk1BUklORVlFTExPVyBTVUJNQVJJTkU=",
            ),
            (stair_bridge::CONTROL_TOKEN_WORKER, "w"),
            (stair_bridge::CONTROL_TOKEN_TABLE_API, "t"),
        ] {
            std::fs::write(dir.join(name), value).expect("secret file");
        }
        let mut config = Config::new(
            CatalogStoreBackend::Mem,
            "127.0.0.1:0".parse().expect("addr"),
        );
        config.secrets = SecretSource::with_root(&dir);
        let ports = loopback_ports().await;
        let shutdown = CancellationToken::new();
        let generations = Mutex::new(0);

        let result = run_generations(
            &shutdown,
            &ports,
            Backoff::seeded(17),
            reconnect::classify,
            || db.connect(),
            |sql| sql.fence_epoch(),
            |sql, stop| {
                let mut n = generations.lock().expect("lock");
                *n += 1;
                let n = *n;
                let (config, shutdown, ports, db) = (config.clone(), shutdown.clone(), &ports, &db);
                async move {
                    if n == 2 {
                        shutdown.cancel();
                        return Ok(Ended::Shutdown);
                    }
                    let _newer = db.connect().await.expect("a second owner takes the fence");
                    let ended =
                        serve_generation(config, None, ports, sql, Instant::now(), stop).await;
                    assert!(
                        matches!(ended, Err(BootError::OwnershipLost(LostReason::Fenced))),
                        "{ended:?}"
                    );
                    ended
                }
            },
        )
        .await;
        let _ = std::fs::remove_dir_all(&dir);
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(*generations.lock().expect("lock"), 2);
    }

    /// RV9: a transition the previous generation started, held open across a
    /// lost lock session, commits; the reconnect's takeover waits for it
    /// (AV1, AV6) and serves under a higher epoch. The lost session is
    /// simulated: SQLite has no lock session to lose.
    #[tokio::test]
    async fn reconnect_lets_a_held_transition_of_the_old_generation_commit() {
        let db = TempCatalog::new("held");
        let shutdown = CancellationToken::new();
        let stores = Mutex::new(Vec::new());
        let (release, wait) = oneshot::channel::<()>();
        let (started_tx, started_rx) =
            oneshot::channel::<tokio::task::JoinHandle<Result<(), StoreError>>>();
        let started_tx = Mutex::new(Some(started_tx));
        let wait = Mutex::new(Some(wait));
        let ports = loopback_ports().await;
        let run = run_generations(
            &shutdown,
            &ports,
            Backoff::seeded(13),
            reconnect::classify,
            || async {
                let store = db.connect().await?;
                stores.lock().expect("lock").push(Arc::clone(&store));
                Ok(store)
            },
            |sql| sql.fence_epoch(),
            |sql, stop| {
                let first = stores.lock().expect("lock").len() == 1;
                let hold = wait.lock().expect("lock").take();
                let started = started_tx.lock().expect("lock").take();
                let shutdown = shutdown.clone();
                async move {
                    if !first {
                        shutdown.cancel();
                        return Ok(until_lost(sql, stop).await);
                    }
                    let hold: Hold = Box::pin(async move {
                        let _ = hold.expect("first generation").await;
                        true
                    });
                    let inflight = tokio::spawn({
                        let sql = Arc::clone(&sql);
                        async move { sql.probe(hold).await }
                    });
                    tokio::time::sleep(Duration::from_millis(300)).await;
                    let _ = started.expect("first generation").send(inflight);
                    Ok(Ended::Lost(LostReason::LockSession))
                }
            },
        );
        let release_later = async {
            let inflight = started_rx
                .await
                .expect("the first generation started a transition");
            // Let the reconnect reach the takeover, which must wait.
            tokio::time::sleep(Duration::from_millis(500)).await;
            assert_eq!(
                stores.lock().expect("lock").len(),
                1,
                "takeover did not wait"
            );
            release.send(()).expect("transition is waiting");
            inflight.await.expect("join")
        };
        let (result, held) = tokio::join!(run, release_later);
        assert!(result.is_ok(), "{result:?}");
        assert!(held.is_ok(), "the held transition was {held:?}");
        let stores = stores.lock().expect("lock");
        assert_eq!(stores.len(), 2);
        assert!(stores[1].fence_epoch() > stores[0].fence_epoch());
    }

    /// Records each event's level and its fields as one line.
    struct Capture(Arc<Mutex<Vec<(tracing::Level, String)>>>);

    struct Line(String);

    impl tracing::field::Visit for Line {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            use std::fmt::Write as _;
            let _ = write!(self.0, " {}={value:?}", field.name());
        }
    }

    impl tracing::Subscriber for Capture {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }

        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }

        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

        fn event(&self, event: &tracing::Event<'_>) {
            let mut line = Line(String::new());
            event.record(&mut line);
            self.0
                .lock()
                .expect("lock")
                .push((*event.metadata().level(), line.0));
        }

        fn enter(&self, _: &tracing::span::Id) {}

        fn exit(&self, _: &tracing::span::Id) {}
    }
}
