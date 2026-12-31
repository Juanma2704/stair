// SPDX-License-Identifier: Apache-2.0
//! Entrypoint: one process, every server role (P13.7 D3). `all` runs the controller, one worker
//! and the Table API in one Tokio runtime; a role subcommand runs that role alone. The roles
//! keep their ports, so no code path differs between one process and three.

mod auth;
mod bootstrap;
mod check_config;
mod cli;
mod defaults;
mod healthcheck;
mod lake_bootstrap;
mod lake_config;
mod sidecar;
mod supervise;

use std::error::Error;
use std::future::Future;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::Path;
use std::process::exit;

use cli::{Command, LakeBootstrap, Role, USAGE, parse};
use stair_bridge::SecretSource;
use stair_rt::Deployment;
use stair_table::{AuthMode, Authz};
use stair_worker::FunctionRights;
use supervise::Supervisor;

const EXIT_BOOT: i32 = 1;
const EXIT_CONFIG: i32 = 2;
const ORG_LISTEN: &str = "STAIR_ORG_LISTEN";

fn main() -> ! {
    let _ = dotenvy::dotenv();
    // SAFETY: no thread but this one exists yet.
    unsafe { defaults::fill_deployment_default() };
    stair_rt::init_tracing();

    let command = parse(std::env::args().skip(1)).unwrap_or_else(|err| {
        tracing::error!(error = &err as &dyn Error, "{USAGE}");
        exit(EXIT_CONFIG);
    });
    match command {
        Command::All => {
            // SAFETY: no thread but this one exists before `run_process` builds the runtime.
            unsafe { defaults::fill_loopback_defaults() };
            require_secrets(None);
            let plan = fill_lake_env();
            config_or_exit(
                "loopback",
                sidecar::loopback::check(|key| std::env::var(key).ok()),
            );
            let (controller, worker, table_api) = all_configs();
            let rights = function_rights();
            warn_unauthenticated(&table_api);
            let mint_bootstrap = controller.deployment == Deployment::Oss;
            let controller_url = table_api.controller_url.clone();
            serve_after(prepare_lakekeeper(plan), move |roles, lake| {
                if let Some(running) = lake.running {
                    sidecar::start(roles, running);
                }
                if lake.reapply_orgs {
                    start_reapply(roles);
                }
                start_controller(roles, controller);
                start_worker(roles, worker, rights);
                start_table_api(roles, table_api);
                if mint_bootstrap {
                    start_bootstrap(roles, controller_url);
                }
            })
        }
        Command::Controller => {
            require_secrets(Some(Role::Controller));
            let config = config_or_exit("controller", stair_controller::Config::from_env());
            serve(move |roles| start_controller(roles, config))
        }
        Command::Worker => {
            require_secrets(Some(Role::Worker));
            let config = config_or_exit("worker", stair_worker::Config::from_env());
            let rights = function_rights();
            serve(move |roles| start_worker(roles, config, rights))
        }
        Command::TableApi => {
            require_secrets(Some(Role::TableApi));
            let config = config_or_exit("table-api", stair_table_api::Config::from_env());
            warn_unauthenticated(&config);
            serve(move |roles| start_table_api(roles, config))
        }
        Command::CheckConfig(role) => check_config(role),
        Command::Healthcheck => healthcheck::run(),
        Command::AdminTokenRotate => rotate_admin_token(),
        Command::LakeBootstrap(flags) => lake_bootstrap_command(&flags),
    }
}

/// The three role configurations of `all`; exits on the first one that is invalid.
fn all_configs() -> (
    stair_controller::Config,
    stair_worker::Config,
    stair_table_api::Config,
) {
    (
        config_or_exit("controller", stair_controller::Config::from_env()),
        config_or_exit("worker", stair_worker::Config::from_env()),
        config_or_exit("table-api", stair_table_api::Config::from_env()),
    )
}

/// What the worker calls scheduled functions with: the open edition's gate, and the auth mode
/// the controller and the Table API read too (P12.46 PD4). Exits when the mode is invalid.
fn function_rights() -> FunctionRights {
    FunctionRights {
        gate: Authz::open().gate,
        mode: config_or_exit("worker", AuthMode::from_env()),
    }
}

/// Resolves the Lake storage set into the PgLog and Iceberg variables; exits when it is invalid.
fn fill_lake_env() -> lake_config::LakePlan {
    let plan = config_or_exit("lake", lake_config::LakePlan::from_env());
    // SAFETY: only the main thread exists; the callers run before the Tokio runtime starts.
    unsafe { lake_config::fill_env(&plan) };
    plan
}

/// What the Lakekeeper prelude leaves for the roles.
struct PreparedLake {
    running: Option<sidecar::Running>,
    /// Lakekeeper was bootstrapped by this start, so Lake tables the controller deferred wait
    /// for an apply.
    reapply_orgs: bool,
}

fn management() -> lake_bootstrap::Management {
    lake_bootstrap::Management::new(SocketAddr::from((
        Ipv4Addr::LOCALHOST,
        sidecar::LISTEN_PORT,
    )))
}

/// Starts Lakekeeper when the plan runs it here (A1-D4), then bootstraps it when the operator
/// set `STAIR_LAKEKEEPER_ACCEPT_TERMS` (A1-D6). A Lakekeeper that cannot start or bootstrap never
/// stops the roles: Lake is left without it.
async fn prepare_lakekeeper(plan: lake_config::LakePlan) -> PreparedLake {
    let none = PreparedLake {
        running: None,
        reapply_orgs: false,
    };
    let lake_config::LakePlan::Internal(internal) = plan else {
        return none;
    };
    let launch = match sidecar::Launch::for_internal(&internal).await {
        Ok(launch) => launch,
        Err(err) => {
            tracing::error!(error = &err as &dyn Error, "Lake is degraded");
            return none;
        }
    };
    let Some(running) = launch.prepare().await else {
        return none;
    };
    let accepted = internal
        .accept_terms
        .then_some(lake_bootstrap::Method::Variable);
    let record = Path::new(lake_bootstrap::TERMS_RECORD);
    let outcome = match internal.warehouse() {
        Some(warehouse) => {
            lake_bootstrap::ensure(&management(), &warehouse, accepted, record).await
        }
        None => Err(lake_bootstrap::Error::NoStorageKeys),
    };
    let reapply_orgs = match outcome {
        Ok(lake_bootstrap::Outcome::Ready { bootstrapped_now }) => bootstrapped_now,
        Ok(lake_bootstrap::Outcome::WaitingForTerms) => false,
        Err(err) => {
            tracing::error!(error = &err as &dyn Error, "Lake is degraded");
            false
        }
    };
    PreparedLake {
        running: Some(running),
        reapply_orgs,
    }
}

/// `stair-server lake bootstrap`: the operator's way to accept Lakekeeper's terms (A1-D6) and to
/// replace the warehouse credential. Talks to the Lakekeeper and controller of a running `all`.
fn lake_bootstrap_command(flags: &LakeBootstrap) -> ! {
    // SAFETY: no thread but this one exists.
    unsafe { defaults::fill_loopback_defaults() };
    let lake_config::LakePlan::Internal(internal) = fill_lake_env() else {
        tracing::error!(
            "Lake runs without a Lakekeeper in this process; there is nothing to bootstrap"
        );
        exit(EXIT_CONFIG);
    };
    if !flags.accept_terms && !flags.reset_credential {
        println!(
            "Lakekeeper's terms of use: {}\nRead them, then run again with --accept-lakekeeper-terms",
            lake_bootstrap::TERMS_LINK
        );
        exit(EXIT_CONFIG);
    }
    let Some(warehouse) = internal.warehouse() else {
        tracing::error!(
            error = &lake_bootstrap::Error::NoStorageKeys as &dyn Error,
            "cannot bootstrap"
        );
        exit(EXIT_CONFIG);
    };
    if flags.accept_terms {
        println!("Lakekeeper's terms of use: {}", lake_bootstrap::TERMS_LINK);
    }
    let org_url = format!("http://{}", std::env::var(ORG_LISTEN).unwrap_or_default());
    let run = async {
        let api = management();
        if flags.accept_terms {
            let record = Path::new(lake_bootstrap::TERMS_RECORD);
            let method = Some(lake_bootstrap::Method::Command);
            lake_bootstrap::ensure(&api, &warehouse, method, record).await?;
        }
        if flags.reset_credential {
            api.reset_credential(&warehouse).await?;
        }
        if flags.accept_terms {
            match lake_bootstrap::GrpcOrgs::connect(&org_url) {
                Ok(orgs) => {
                    lake_bootstrap::reapply_all(&orgs, &stair_rt::CancellationToken::new()).await;
                }
                Err(err) => tracing::warn!(error = &err as &dyn Error, "orgs not re-applied"),
            }
        }
        Ok::<(), lake_bootstrap::Error>(())
    };
    let done = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|err| err.to_string())
        .and_then(|runtime| runtime.block_on(run).map_err(|err| err.to_string()));
    match done {
        Ok(()) => exit(0),
        Err(message) => {
            tracing::error!(message, "lake bootstrap failed");
            exit(EXIT_BOOT);
        }
    }
}

/// Re-applies the orgs once the controller is up, then idles like the `bootstrap` role.
fn start_reapply(roles: &mut Supervisor) {
    roles.start("lake-reapply", |stop| async move {
        let org_url = format!("http://{}", std::env::var(ORG_LISTEN).unwrap_or_default());
        match lake_bootstrap::GrpcOrgs::connect(&org_url) {
            Ok(orgs) => lake_bootstrap::reapply_all(&orgs, &stop).await,
            Err(err) => tracing::warn!(error = &err as &dyn Error, "orgs not re-applied"),
        }
        stop.cancelled().await;
        Ok::<(), std::convert::Infallible>(())
    });
}

/// Stops the start at the first missing or invalid secret, naming it. Creates nothing (A3-D6).
fn require_secrets(role: Option<Role>) {
    if let Some(problem) = check_config::secret_problems(&SecretSource::from_env(), role).first() {
        tracing::error!("{problem}");
        exit(EXIT_CONFIG);
    }
}

/// Prints the effective configuration, then every problem on its own line; exits non-zero when
/// there is one (A3-D4). With a role it fills no defaults and checks that role alone.
fn check_config(role: Option<Role>) -> ! {
    let plan = role.is_none().then(|| {
        // SAFETY: no thread but this one exists.
        unsafe { defaults::fill_loopback_defaults() };
        let plan = fill_lake_env();
        config_or_exit(
            "loopback",
            sidecar::loopback::check(|key| std::env::var(key).ok()),
        );
        plan
    });
    let mode = AuthMode::from_env();
    let names = std::env::vars_os().filter_map(|(name, _)| name.into_string().ok());
    let mode_name = mode.as_ref().map_or("invalid", |mode| mode.as_str());
    println!(
        "{}",
        check_config::render(|name| std::env::var(name).ok(), mode_name, names)
    );
    if let Some(lake_config::LakePlan::Internal(internal)) = &plan
        && lake_bootstrap::waiting_for_terms(internal, Path::new(lake_bootstrap::TERMS_RECORD))
    {
        println!("lake: waiting for terms acceptance");
    }
    let problems = check_config::problems(
        |name| std::env::var(name).ok(),
        &SecretSource::from_env(),
        role,
    );
    for problem in &problems {
        println!("problem: {problem}");
    }
    if !problems.is_empty() {
        exit(EXIT_CONFIG);
    }
    if role.is_none() {
        config_or_exit("table-api", mode);
        all_configs();
    }
    exit(0);
}

/// Mints a new `bootstrap` token through the running controller and writes it to the token file.
fn rotate_admin_token() -> ! {
    // SAFETY: no thread but this one exists.
    unsafe { defaults::fill_loopback_defaults() };
    let table_api = config_or_exit("table-api", stair_table_api::Config::from_env());
    let file = bootstrap::token_file();
    let rotated = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(bootstrap::Error::from)
        .and_then(|runtime| {
            runtime.block_on(async {
                let control = bootstrap::GrpcControl::connect(&table_api.controller_url)?;
                bootstrap::rotate(&control, &file).await
            })
        });
    match rotated {
        Ok(()) => {
            println!("new admin token written to {}", file.display());
            exit(0);
        }
        Err(err) => {
            tracing::error!(error = &err as &dyn Error, "admin token rotation failed");
            exit(EXIT_BOOT);
        }
    }
}

/// Under `off` the Table API checks no credential: warn on every start (OS-6).
fn warn_unauthenticated(table_api: &stair_table_api::Config) {
    if let Ok(mode) = AuthMode::from_env() {
        auth::warn_unauthenticated(mode, table_api.listen);
    }
}

/// First start on an empty catalog mints the bootstrap token (D6). The role then idles, because
/// the supervisor stops every role when one returns.
fn start_bootstrap(roles: &mut Supervisor, controller_url: String) {
    roles.start("bootstrap", move |stop| async move {
        let control = bootstrap::GrpcControl::connect(&controller_url)?;
        bootstrap::first_start(&control, &bootstrap::token_file(), &stop).await?;
        stop.cancelled().await;
        Ok::<(), bootstrap::Error>(())
    });
}

fn start_controller(roles: &mut Supervisor, config: stair_controller::Config) {
    roles.start("controller", |stop| stair_controller::run(config, stop));
}

fn start_worker(roles: &mut Supervisor, config: stair_worker::Config, rights: FunctionRights) {
    roles.start("worker", |stop| stair_worker::run(config, rights, stop));
}

fn start_table_api(roles: &mut Supervisor, config: stair_table_api::Config) {
    roles.start("table-api", |stop| stair_table_api::run(config, stop));
}

fn config_or_exit<C, E: Error + 'static>(role: &str, config: Result<C, E>) -> C {
    config.unwrap_or_else(|err| {
        tracing::error!(role, error = &err as &dyn Error, "invalid configuration");
        exit(EXIT_CONFIG);
    })
}

/// Runs what `start` spawns; the roles stop in reverse start order (V38).
fn serve(start: impl FnOnce(&mut Supervisor) + Send + 'static) -> ! {
    serve_after(async {}, move |roles, ()| start(roles))
}

/// As [`serve`], after `prelude` finishes; `start` gets its output. A shutdown during the
/// prelude ends the process before any role starts.
fn serve_after<Prelude: Send + 'static>(
    prelude: impl Future<Output = Prelude> + Send + 'static,
    start: impl FnOnce(&mut Supervisor, Prelude) + Send + 'static,
) -> ! {
    stair_rt::run_process(move |shutdown| async move {
        let prepared = tokio::select! {
            prepared = prelude => prepared,
            () = shutdown.cancelled() => return,
        };
        let mut roles = Supervisor::new();
        start(&mut roles, prepared);
        if roles.run(shutdown).await.is_err() {
            exit(EXIT_BOOT);
        }
    })
}
