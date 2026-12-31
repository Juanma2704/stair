// SPDX-License-Identifier: Apache-2.0
mod access_tokens;
mod api_keys;
pub mod auth;
mod cli_login;
pub mod config;
pub mod database_login;
pub mod directory;
pub mod edition;
pub mod files;
pub mod instance;
pub mod integrations_forward;
pub mod lake_engine;
pub mod lake_front;
mod legacy;
pub mod logs;
mod metrics;
pub mod org_config;
mod origin;
pub mod rest;
mod run_log;
pub mod seal;
mod service_token;
mod tokens;
mod traced;
mod usage;
pub mod whoami;

use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

pub use api_keys::{KeySecrets, RemovedKey};
use auth::{Authn, authenticate};
use axum::middleware::{from_fn, from_fn_with_state};
use axum::{Extension, Router};
use stair_bridge::{
    CONTROL_TOKEN_TABLE_API, FilesS3Config, LakeLogKind, LakeLogKindError, PgLogError, S3Blobs,
    SecretError, SecretName, SecretSource,
};
#[cfg(feature = "kafka")]
use stair_bridge::{KafkaConfig, KafkaLog};
use stair_control::leader::Controllers;
use stair_control::pb::control::stair_control_client::StairControlClient;
use stair_control::pb::control::{GetInstanceConfigRequest, GetInstanceConfigResponse};
use stair_control::pb::org::stair_org_client::StairOrgClient;
use stair_control::{Credential, CredentialClient, FetchError};
use stair_files::FileService;
use stair_metrics::{Exporter, ExporterConfig, ExporterError};
use stair_rt::Deployment;
use stair_runlog::RunLog;
use stair_table::{
    AuthMode, AuthModeError, ChangeLogs, LakeEngine, OrgDatabases, TableDirectory, TableService,
};
use stair_usage::Counters;
use tokio::net::TcpStream;
use tokio_util::sync::CancellationToken;
use tonic::service::Interceptor;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Channel, Endpoint, Uri};
use tonic::{Request, Status};

pub use config::{Admin, Config, ConfigError, Limits};
use database_login::DatabaseLoginState;
use directory::GrpcDirectory;
use edition::{Composed, EditionContext, OpenEdition, TableApiEdition};
use files::FilesStore;
use instance::InstanceView;
use lake_engine::FlightLakeEngine;
use lake_front::{ControllerTokens, FrontEngine, LakeFront};
#[cfg(feature = "kafka")]
use logs::SharedLog;
use logs::{OrgPgLogs, OrgSecrets, check_pglog_env};
use org_config::{AdminToken, OrgConfigState, SourceState};
use rest::AppState;
use rest::stage::Stage;
pub use service_token::ensure_global_token;
#[cfg(feature = "kafka")]
use stair_table::LogFormat;
/// The fake controller of the token routes, for the source-route tests.
#[cfg(feature = "test-util")]
pub use tokens::fake::FakeControl;

/// Adds the bootstrap token to every control call. `intercept()` hides its type, so this names
/// it for the fields and impls that hold a [`Controller`].
#[derive(Clone)]
pub struct ControlAuth(pub CredentialClient);

impl Interceptor for ControlAuth {
    fn call(&mut self, request: Request<()>) -> Result<Request<()>, Status> {
        self.0.intercept().call(request)
    }
}

/// The controller client every call of this process holds.
pub type Controller = StairControlClient<InterceptedService<Channel, ControlAuth>>;

/// The org client of the admin routes. It sends the same bootstrap token: the controller's org
/// listener admits only the Table API token (P13.7 ticket 12a).
pub(crate) type OrgClient = StairOrgClient<InterceptedService<Channel, ControlAuth>>;

#[derive(Debug, thiserror::Error)]
pub enum RunError {
    #[error("control token: {0}")]
    ControlToken(#[from] SecretError),
    #[error("token hashes from the controller: {0}")]
    TokenHashes(#[from] FetchError),
    #[error(transparent)]
    AuthMode(#[from] AuthModeError),
    #[error(transparent)]
    Config(#[from] ConfigError),
    #[error("controller url: {0}")]
    Controller(String),
    #[error("instance config from the controller: {0}")]
    InstanceConfig(String),
    /// Files are on and `STAIR_AUTH_MODE` is not `enforce` (Phase 15 D2).
    #[error("files need STAIR_AUTH_MODE=enforce")]
    FilesNeedEnforce,
    #[error("files: {0}")]
    Files(String),
    #[error("kafka: {0}")]
    Kafka(String),
    #[error(transparent)]
    LakeLog(#[from] LakeLogKindError),
    #[error("pglog: {0}")]
    PgLog(#[from] PgLogError),
    #[error("listener: {0}")]
    Listen(#[from] std::io::Error),
    /// `STAIR_METRICS_LISTEN` or its token is not usable (P13.9 D6).
    #[error("metrics: {0}")]
    Metrics(#[from] ExporterError),
    /// The edition does not serve `STAIR_DEPLOYMENT` (PD7); the open edition refuses `cloud`.
    #[error("{deployment} needs a build with the kernel feature")]
    NeedsKernel { deployment: &'static str },
    /// The forward's HTTP client did not build (P14.6 E4).
    #[error("integrations forward client: {0}")]
    IntegrationClient(#[from] reqwest::Error),
    /// `STAIR_ORG_PG_SSLROOTCERT` is refused or unusable (P13.7 A2-D6).
    #[error("org Postgres TLS roots: {0}")]
    OrgTls(#[from] stair_bridge::tls::TlsError),
    #[error(transparent)]
    LakeFront(#[from] lake_front::LakeFrontError),
}

/// `STAIR_DEPLOYMENT`: unset or blank is `cloud`; any other unknown value refuses to start.
fn deployment_from(raw: Option<&str>) -> Result<Deployment, ConfigError> {
    match raw {
        None | Some("") => Ok(Deployment::Cloud),
        Some(raw) => Deployment::parse(raw).ok_or(ConfigError::Invalid(Deployment::ENV)),
    }
}

/// How long boot waits for the controller's instance config (P13.1 B-14): it may start after
/// this process, and the worker must register before it can name a query address.
const INSTANCE_CONFIG_ATTEMPTS: u32 = 60;
const INSTANCE_CONFIG_RETRY: Duration = Duration::from_secs(1);
/// For one of the Lake engine's addresses to accept a connection.
const LAKE_CONNECT_LIMIT: Duration = Duration::from_secs(1);

/// Where the scrape endpoint listens when `STAIR_METRICS_LISTEN` is unset (P13.9 D6).
const METRICS_LISTEN: std::net::SocketAddr = std::net::SocketAddr::V4(std::net::SocketAddrV4::new(
    std::net::Ipv4Addr::LOCALHOST,
    9461,
));

pub fn router(state: AppState) -> Router {
    rest::router(state)
}

/// The open build: [`run_with`] over [`OpenEdition`].
pub async fn run(config: Config, shutdown: CancellationToken) -> Result<(), RunError> {
    run_with(config, Arc::new(OpenEdition), shutdown).await
}

/// Parses `STAIR_AUTH_MODE` before anything binds, so an unknown value never serves.
pub async fn run_with(
    config: Config,
    edition: Arc<dyn TableApiEdition>,
    shutdown: CancellationToken,
) -> Result<(), RunError> {
    serve(AuthMode::from_env(), edition, config, shutdown).await
}

/// The edition must serve the deployment; the open one refuses `cloud` (P13.6 PD20, P13.7 PD7).
fn require_served(edition: &dyn TableApiEdition, deployment: Deployment) -> Result<(), RunError> {
    if edition.serves(deployment) {
        return Ok(());
    }
    let deployment = match deployment {
        Deployment::Dev => "dev",
        Deployment::Oss => "oss",
        Deployment::Cloud => "cloud",
    };
    Err(RunError::NeedsKernel { deployment })
}

async fn serve(
    mode: Result<AuthMode, AuthModeError>,
    edition: Arc<dyn TableApiEdition>,
    config: Config,
    shutdown: CancellationToken,
) -> Result<(), RunError> {
    stair_bridge::tls::install_from_env()?;
    let auth_mode = mode?;
    log_mode(auth_mode);
    let deployment = deployment_from(std::env::var(Deployment::ENV).ok().as_deref())?;
    require_served(edition.as_ref(), deployment)?;
    tracing::info!(
        edition = edition.name().as_str(),
        ?deployment,
        "authorization edition"
    );
    let secrets = SecretSource::from_env();
    let metrics = ExporterConfig::from_env(METRICS_LISTEN, |name| secrets.resolve_bytes(name))?;
    stair_metrics::init_process("table_api", edition.name());
    metrics::init();
    stair_table::init_metrics();
    stair_bridge::init_metrics();
    let (admin_token, org_service) = config.admin.as_ref().map_or((None, None), |admin| {
        (admin.token.clone(), Some(admin.org_url.clone()))
    });
    let token = secrets.resolve(&SecretName::parse(CONTROL_TOKEN_TABLE_API)?)?;
    let controller = controllers(&config.controller_url)?;
    let channel = controller.channel();
    let credentials =
        CredentialClient::new(channel.clone(), Credential::new(token.expose().clone()));
    let authn = Authn::from_env(auth_mode, credentials.clone(), admin_token.clone())?;
    let control = StairControlClient::with_interceptor(channel, ControlAuth(credentials.clone()));
    let read_instance = |tenancy_only: bool| {
        let control = control.clone();
        move || {
            let mut control = control.clone();
            async move {
                control
                    .get_instance_config(GetInstanceConfigRequest { tenancy_only })
                    .await
                    .map(tonic::Response::into_inner)
            }
        }
    };
    let instance = instance_config(
        read_instance(false),
        INSTANCE_CONFIG_ATTEMPTS,
        INSTANCE_CONFIG_RETRY,
    )
    .await?;
    let tenancy = InstanceView::of_boot(instance.tenancy, read_instance(true));
    files_need_enforce(instance.files, auth_mode)?;
    let grpc_directory = Arc::new(GrpcDirectory::new(
        control.clone(),
        config.directory_ttl,
        config.directory_stale,
    ));
    let directory: Arc<dyn TableDirectory> = Arc::clone(&grpc_directory) as _;
    let org_secrets = OrgSecrets::from_env(credentials.clone(), secrets.clone());
    let lake_on = instance.lake_endpoint.is_some();
    let change_logs = change_logs(
        LakeLogKind::from_env()?,
        lake_on,
        &secrets,
        &org_secrets,
        &config,
    )
    .await?;
    let engine = instance.lake_endpoint.map(|_| {
        let control = control.clone();
        Arc::new(FlightLakeEngine::new(
            move || lake_address(control.clone()),
            controller.connections(),
            credentials.clone(),
            config.limits.bounds.unavailable_retry_after,
        )) as Arc<dyn LakeEngine>
    });
    let orgs = OrgDatabases::new(org_secrets, auth_mode);
    let Composed {
        orgs,
        authz,
        credentials: kernel_layer,
        routes: access_routes,
        keys,
    } = if deployment == Deployment::Oss {
        Composed::open(orgs)
    } else {
        edition.compose(EditionContext {
            mode: auth_mode,
            secrets: secrets.clone(),
            orgs,
            directory: Arc::clone(&directory),
            bounds: config.limits.bounds.clone(),
        })?
    };
    let authority = Arc::clone(&authz.authority);
    // Under `off` the kernel is not read, so no key is asked about.
    let keys = keys.filter(|_| auth_mode == AuthMode::Enforce);
    let lake = engine.is_some();
    let (run_log, run_log_flusher) = RunLog::new(Arc::new(run_log::TableApiLogSink::new(
        Arc::clone(&grpc_directory),
        Arc::clone(&orgs),
        Arc::clone(&change_logs),
        config.limits.bounds.clone(),
    )));
    let service = Arc::new(
        TableService::new(
            Arc::clone(&directory),
            change_logs,
            Arc::clone(&orgs),
            engine,
            config.limits.bounds.clone(),
            config.directory_ttl,
        )
        .with_authz(authz),
    );
    let authn = Arc::new(
        authn
            .with_authority(Arc::clone(&authority), kernel_layer)
            .with_run_log(run_log.clone())
            .with_instance(tenancy.clone()),
    );
    let max_body_bytes = config.limits.max_body_bytes;
    let forward = integrations_forward::routes(integrations_forward::ForwardState::new(
        config
            .integrations_sources
            .as_ref()
            .map(|sources| sources.url.clone()),
        Arc::clone(&authority),
        config.integrations_forward_timeout(),
        max_body_bytes,
        config.limits.bounds.max_result_bytes,
    )?);
    let limits = Arc::new(config.limits);
    let run_orgs = Arc::clone(&orgs);
    let files = if instance.files {
        Some(file_routes(directory, orgs, config.files, &limits).await?)
    } else {
        None
    };
    let access =
        access_routes.map(|routes| routes(Arc::clone(&service), KeySecrets::new(control.clone())));
    let server = whoami::server_facts(&limits, files.is_some(), lake);
    let whoami = whoami::routes(Arc::clone(&authority), auth_mode, server);
    let front_engine = Arc::clone(&service) as Arc<dyn FrontEngine>;
    let state = AppState {
        service,
        limits,
        stage: Stage::CURRENT,
        auth_mode,
    };
    // No request is served before the first token-hash list: an empty set refuses every token.
    credentials.first_hashes(&shutdown).await?;
    credentials.spawn_refresh(shutdown.clone());
    let listener = tokio::net::TcpListener::bind(config.listen).await?;
    if let Some(exporter) = Exporter::bind(metrics).await? {
        drop(exporter.spawn(shutdown.clone()));
    }
    if let Some(address) = config.lake_front_listen {
        // The front checks no caller: the link is the project (P13.13 D4).
        let tokens = ControllerTokens::new(credentials.clone(), control.clone());
        let front = LakeFront::new(front_engine, Arc::new(tokens))?;
        let listener = tokio::net::TcpListener::bind(address).await?;
        tokio::spawn(front.serve(listener, shutdown.clone()));
    }
    if let Some(view) = &tenancy {
        tokio::spawn(Arc::clone(view).keep_fresh(shutdown.clone()));
    }
    let guard = || from_fn_with_state(Arc::clone(&authn), authenticate);
    let log_routes = rest::run_log::routes(rest::run_log::LogState {
        app: state.clone(),
        directory: grpc_directory,
        log: run_log.clone(),
        edition: edition.name(),
        egress_service: config.integrations_egress_service,
    });
    let run_routes = rest::runs::routes(rest::runs::RunsState {
        app: state.clone(),
        orgs: run_orgs,
    });
    // The function route records into the execution log (P21.1).
    let mut app = router(state).layer(Extension(run_log)).route_layer(guard());
    app = app.merge(log_routes.route_layer(guard()));
    app = app.merge(run_routes.route_layer(guard()));
    if let Some(files) = files {
        app = app.merge(files.route_layer(guard()));
    }
    if let Some(org_url) = org_service.filter(|_| mounts_org_config(auth_mode, &admin_token)) {
        let channel = controller_channel(&org_url)?;
        let org_client = Arc::new(StairOrgClient::with_interceptor(
            channel,
            ControlAuth(credentials.clone()),
        ));
        let database_login = DatabaseLoginState {
            api: org_client.clone(),
            token: admin_token.clone(),
            deadline: config.apply_timeout,
        };
        let org_config = OrgConfigState {
            api: org_client,
            token: admin_token,
            max_body_bytes,
            apply_timeout: config.apply_timeout,
            require_organization: edition.name() == stair_metrics::Edition::Enterprise,
            keys: keys.clone(),
        };
        let sources = org_config::source_routes(SourceState {
            config: org_config.clone(),
            authority: Arc::clone(&authority),
            control: control.clone(),
            sources: config.integrations_sources.clone(),
        });
        app = app.merge(org_config::routes(org_config).route_layer(guard()));
        app = app.merge(sources.route_layer(guard()));
        app = app.merge(database_login::routes(database_login).route_layer(guard()));
    }
    app = app.merge(forward.route_layer(guard()));
    app = app.merge(whoami.route_layer(guard()));
    app = app.merge(instance::routes(tenancy).route_layer(guard()));
    if let Some(access) = access {
        app = app.merge(access.route_layer(guard()));
    }
    // Under `off` the route layer answers 403, as on the access routes (D6).
    app = app.merge(access_tokens::routes(control.clone()).route_layer(guard()));
    if auth_mode == AuthMode::Enforce {
        let org_tokens = match keys {
            Some(keys) => api_keys::routes(control.clone(), keys, Arc::clone(&authority)),
            None => tokens::org_routes(control.clone()),
        };
        app = app.merge(org_tokens.route_layer(guard()));
        app = app.merge(tokens::routes(control.clone()).route_layer(guard()));
        app = app.merge(usage::route::routes(Arc::new(control.clone())).route_layer(guard()));
    }
    if let Some(login) = config.cli_login {
        app = app.merge(cli_login::routes(login).route_layer(guard()));
    }
    // P20.1 D7: outside the route layers, so it sees the status the caller gets.
    let counters = Arc::new(Counters::default());
    let app = app.layer(from_fn_with_state(
        Arc::clone(&counters),
        usage::layer::count_request,
    ));
    // Outermost, so refused and unmatched requests are counted too.
    let app = app.layer(from_fn(metrics::track));
    let drained = CancellationToken::new();
    let flushing = tokio::spawn(usage::flush_every_window(
        usage::flusher(counters, control),
        drained.clone(),
    ));
    let logging = tokio::spawn(run_log_flusher.run(drained.clone().cancelled_owned()));
    let served = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown.cancelled_owned())
        .await;
    // Only after the last request is answered, so its count and entry are in the closing flush.
    drained.cancel();
    if let Err(error) = flushing.await {
        tracing::error!(%error, "usage flush task failed");
    }
    if let Err(error) = logging.await {
        tracing::error!(%error, "execution log flush task failed");
    }
    served?;
    Ok(())
}

/// A channel to whichever of `addresses` leads (P13.11 D3).
fn controller_channel(addresses: &str) -> Result<Channel, RunError> {
    Ok(controllers(addresses)?.channel())
}

fn controllers(addresses: &str) -> Result<Controllers, RunError> {
    Controllers::parse(addresses).map_err(|error| RunError::Controller(error.to_string()))
}

/// Where the Lake engine answers now, asked of the controller (P13.11 D8).
async fn lake_address(mut control: Controller) -> Option<SocketAddr> {
    let reply = control
        .get_instance_config(GetInstanceConfigRequest::default())
        .await
        .ok()?
        .into_inner();
    accepting(&reply.query_address).await
}

/// The address of `query_address` that accepts a connection, of every one its name has.
async fn accepting(query_address: &str) -> Option<SocketAddr> {
    let address: Uri = query_address.parse().ok()?;
    let connect = TcpStream::connect(address.authority()?.as_str());
    let stream = tokio::time::timeout(LAKE_CONNECT_LIMIT, connect)
        .await
        .ok()?;
    stream.ok()?.peer_addr().ok()
}

/// The org config routes need the org service. Under `enforce` issuer admins reach them with no
/// admin token (PD11); under `off` the admin token alone mounts them (OC-L2).
fn mounts_org_config(mode: AuthMode, admin_token: &Option<AdminToken>) -> bool {
    mode == AuthMode::Enforce || admin_token.is_some()
}

/// D2: files are on only under `STAIR_AUTH_MODE=enforce`, so the role probe refuses a Table API
/// role that owns the file tables. Checked before the listener binds.
fn files_need_enforce(files: bool, mode: AuthMode) -> Result<(), RunError> {
    if files && mode != AuthMode::Enforce {
        return Err(RunError::FilesNeedEnforce);
    }
    Ok(())
}

/// What the controller says about this instance: where the worker serves the Lake engine, if it
/// is on (P13.1 D19), whether files are on (Phase 15 PD3), and in the whole reply which org it
/// serves (P13.7 A4-D9).
#[derive(Debug)]
struct InstanceConfig {
    lake_endpoint: Option<Endpoint>,
    files: bool,
    tenancy: GetInstanceConfigResponse,
}

/// Asks the controller for the instance config. A Lake `None` means off, so every Lake read
/// answers 503. A refusal is retried `attempts` times `delay` apart; the last one fails boot
/// rather than serve a Lake path that may be wrong.
async fn instance_config<F, Fut>(
    mut fetch: F,
    attempts: u32,
    delay: Duration,
) -> Result<InstanceConfig, RunError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<GetInstanceConfigResponse, Status>>,
{
    let mut last = String::from("no attempt was made");
    for attempt in 0..attempts {
        if attempt > 0 {
            tokio::time::sleep(delay).await;
        }
        match fetch().await {
            Ok(reply) if !reply.lake_engine => {
                return Ok(InstanceConfig {
                    lake_endpoint: None,
                    files: reply.files,
                    tenancy: reply,
                });
            }
            Ok(reply) => {
                let endpoint = Endpoint::from_shared(reply.query_address.clone())
                    .map_err(|error| RunError::InstanceConfig(error.to_string()))?;
                return Ok(InstanceConfig {
                    lake_endpoint: Some(endpoint),
                    files: reply.files,
                    tenancy: reply,
                });
            }
            Err(status) => {
                tracing::warn!(code = ?status.code(), attempt, "instance config is not ready");
                last = status.message().to_owned();
            }
        }
    }
    Err(RunError::InstanceConfig(last))
}

/// The file service over the process's one directory and session set, and its five routes.
async fn file_routes(
    directory: Arc<dyn TableDirectory>,
    orgs: Arc<OrgDatabases>,
    settings: stair_files::FileSettings,
    limits: &Arc<Limits>,
) -> Result<Router, RunError> {
    let s3 = FilesS3Config::from_env().map_err(|error| RunError::Files(error.to_string()))?;
    let blobs = S3Blobs::connect(&s3)
        .await
        .map_err(|error| RunError::Files(error.to_string()))?;
    let files = FileService::new(
        directory,
        orgs,
        Arc::new(FilesStore(blobs)),
        settings,
        limits.bounds.clone(),
    );
    Ok(rest::files::routes(rest::files::FilesState {
        files: Arc::new(files),
        limits: Arc::clone(limits),
    }))
}

/// The only place this process names a log backend (PD3).
async fn change_logs(
    kind: LakeLogKind,
    lake_on: bool,
    secrets: &SecretSource,
    org_secrets: &OrgSecrets,
    config: &Config,
) -> Result<Arc<dyn ChangeLogs>, RunError> {
    match kind {
        LakeLogKind::Pg => {
            check_pglog_env(secrets, lake_on)?;
            Ok(Arc::new(
                OrgPgLogs::new(
                    secrets.clone(),
                    config.limits.bounds.unavailable_retry_after,
                )
                .with_urls(org_secrets.clone()),
            ))
        }
        #[cfg(not(feature = "kafka"))]
        LakeLogKind::Kafka => Err(RunError::Kafka(
            "this build has no Kafka; rebuild with `--features kafka`".to_owned(),
        )),
        #[cfg(feature = "kafka")]
        LakeLogKind::Kafka => {
            let kafka = KafkaConfig::from_env(secrets)
                .map_err(|error| RunError::Kafka(error.to_string()))?;
            let log = KafkaLog::connect(&kafka)
                .await
                .map_err(|error| RunError::Kafka(error.to_string()))?;
            Ok(Arc::new(SharedLog::new(Arc::new(log), LogFormat::KAFKA_1)))
        }
    }
}

fn log_mode(mode: AuthMode) {
    match mode {
        AuthMode::Off => tracing::warn!(auth_mode = mode.as_str(), "table api auth mode"),
        AuthMode::Enforce => tracing::info!(auth_mode = mode.as_str(), "table api auth mode"),
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::sync::{Arc, Mutex};

    use super::*;

    #[tokio::test]
    async fn p1311_the_controller_channel_takes_a_list_and_refuses_a_missing_port() {
        controller_channel("http://a:6600,b:6600").expect("a list");
        let error = controller_channel("http://a").expect_err("no port");
        assert!(matches!(error, RunError::Controller(_)), "{error}");
    }

    #[test]
    fn control_token_table_api_name_resolves_from_the_secrets_dir() {
        let dir =
            std::env::temp_dir().join(format!("stair-table-api-token-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        std::fs::write(dir.join(CONTROL_TOKEN_TABLE_API), "t").expect("token");

        let token = SecretSource::with_root(&dir)
            .resolve(&SecretName::parse(CONTROL_TOKEN_TABLE_API).expect("valid name"))
            .expect("token resolves");

        assert_eq!(token.expose(), "t");
        std::fs::remove_dir_all(&dir).expect("cleanup");
    }

    #[derive(Clone, Default)]
    struct LogBuf(Arc<Mutex<Vec<u8>>>);

    impl Write for LogBuf {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().expect("log buffer").extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn logged(mode: AuthMode) -> String {
        let buf = LogBuf::default();
        let writer = buf.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::INFO)
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, || log_mode(mode));
        String::from_utf8(buf.0.lock().expect("log buffer").clone()).expect("utf8")
    }

    #[test]
    fn the_mode_is_logged_at_the_level_the_design_names() {
        let off = logged(AuthMode::Off);
        assert!(
            off.contains("WARN") && off.contains("auth_mode=\"off\""),
            "{off}"
        );
        let enforce = logged(AuthMode::Enforce);
        assert!(
            enforce.contains("INFO") && enforce.contains("auth_mode=\"enforce\""),
            "{enforce}"
        );
    }

    #[tokio::test]
    async fn an_unknown_auth_mode_fails_before_any_connection() {
        let config = Config {
            listen: ([127, 0, 0, 1], 0).into(),
            controller_url: "not a url".to_owned(),
            directory_ttl: std::time::Duration::from_secs(1),
            directory_stale: std::time::Duration::from_secs(300),
            limits: Limits::default(),
            apply_timeout: std::time::Duration::from_secs(60),
            files: stair_files::FileSettings::default(),
            admin: None,
            cli_login: None,
            integrations_sources: None,
            integrations_egress_service: None,
            lake_front_listen: None,
        };
        let error = serve(
            Err(AuthModeError),
            Arc::new(OpenEdition),
            config,
            CancellationToken::new(),
        )
        .await
        .expect_err("bogus mode");
        assert!(matches!(error, RunError::AuthMode(_)));
    }

    #[tokio::test]
    async fn p1311_the_lake_address_is_one_of_its_name_that_accepts() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let address = listener.local_addr().expect("address");
        let named = format!("http://localhost:{}", address.port());

        assert_eq!(accepting(&named).await, Some(address));
        for none in ["", "http://127.0.0.1:1", "http://no-port"] {
            assert_eq!(accepting(none).await, None, "{none}");
        }
    }

    fn reply(lake_engine: bool, address: &str) -> GetInstanceConfigResponse {
        GetInstanceConfigResponse {
            lake_engine,
            query_address: address.to_owned(),
            files: false,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn lake_engine_off_builds_no_engine() {
        let config = instance_config(|| async { Ok(reply(false, "")) }, 1, Duration::ZERO)
            .await
            .expect("answered");

        assert!(config.lake_endpoint.is_none());
    }

    #[tokio::test]
    async fn lake_engine_on_uses_the_address_the_controller_names() {
        let endpoint = instance_config(
            || async { Ok(reply(true, "http://worker:6800")) },
            1,
            Duration::ZERO,
        )
        .await
        .expect("answered")
        .lake_endpoint
        .expect("on");

        assert_eq!(endpoint.uri().to_string(), "http://worker:6800/");
    }

    #[tokio::test]
    async fn lake_engine_waits_for_a_worker_to_register_then_succeeds() {
        let calls = std::sync::atomic::AtomicU32::new(0);
        let config = instance_config(
            || {
                let call = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                async move {
                    if call < 2 {
                        return Err(Status::unavailable("no worker serves queries yet"));
                    }
                    Ok(reply(true, "http://worker:6800"))
                }
            },
            5,
            Duration::ZERO,
        )
        .await
        .expect("third call answers");

        assert!(config.lake_endpoint.is_some());
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn lake_engine_a_controller_that_never_answers_fails_boot() {
        let error = instance_config(
            || async { Err(Status::unavailable("no worker serves queries yet")) },
            3,
            Duration::ZERO,
        )
        .await
        .expect_err("bounded");

        assert!(matches!(error, RunError::InstanceConfig(_)));
    }

    #[test]
    fn authn_the_org_config_router_is_mounted_by_the_org_service_under_enforce_only() {
        let token = Some(AdminToken::new(&"t".repeat(32)).unwrap());
        assert!(mounts_org_config(AuthMode::Enforce, &None));
        assert!(mounts_org_config(AuthMode::Enforce, &token));
        assert!(mounts_org_config(AuthMode::Off, &token));
        assert!(!mounts_org_config(AuthMode::Off, &None));
    }

    /// V19, V20: the open edition refuses `cloud` with the P13.6 message; `oss` and `dev` pass.
    #[test]
    fn edition_open_run_refuses_cloud_with_the_kernel_message() {
        for deployment in [Deployment::Oss, Deployment::Dev] {
            assert!(
                require_served(&OpenEdition, deployment).is_ok(),
                "{deployment:?}"
            );
        }
        let error = require_served(&OpenEdition, Deployment::Cloud).expect_err("refused");
        assert_eq!(
            error.to_string(),
            "cloud needs a build with the kernel feature"
        );
    }

    #[test]
    fn select_reads_unset_or_blank_as_cloud_and_refuses_an_unknown_value() {
        assert_eq!(deployment_from(None).ok(), Some(Deployment::Cloud));
        assert_eq!(deployment_from(Some("")).ok(), Some(Deployment::Cloud));
        assert_eq!(deployment_from(Some("oss")).ok(), Some(Deployment::Oss));
        for raw in ["prod", "OSS", " dev"] {
            assert!(
                matches!(
                    deployment_from(Some(raw)),
                    Err(ConfigError::Invalid("STAIR_DEPLOYMENT"))
                ),
                "{raw:?}"
            );
        }
    }

    #[test]
    fn files_on_without_enforce_refuses_to_boot() {
        assert!(matches!(
            files_need_enforce(true, AuthMode::Off),
            Err(RunError::FilesNeedEnforce)
        ));
        assert!(files_need_enforce(true, AuthMode::Enforce).is_ok());
        assert!(files_need_enforce(false, AuthMode::Off).is_ok());
    }

    #[tokio::test]
    async fn the_files_flag_rides_with_or_without_the_lake_engine() {
        for lake in [false, true] {
            let config = instance_config(
                || async {
                    Ok(GetInstanceConfigResponse {
                        lake_engine: lake,
                        query_address: "http://worker:6800".to_owned(),
                        files: true,
                        ..Default::default()
                    })
                },
                1,
                Duration::ZERO,
            )
            .await
            .expect("answered");
            assert!(config.files, "lake {lake}");
        }
    }

    /// P13.7 ticket 12a (SV5): the org client sends the process's bootstrap token, the one the
    /// controller's org listener admits.
    #[tokio::test]
    async fn org_identity_the_org_client_interceptor_sends_the_bootstrap_token() {
        let channel = Endpoint::from_static("http://127.0.0.1:9").connect_lazy();
        let token = "marker-bootstrap-token".to_owned();
        let mut auth = ControlAuth(CredentialClient::new(channel, Credential::new(token)));

        let request = auth.call(Request::new(())).expect("stamped");

        assert_eq!(
            request
                .metadata()
                .get("authorization")
                .and_then(|value| value.to_str().ok()),
            Some("Bearer marker-bootstrap-token")
        );
    }
}
