// SPDX-License-Identifier: Apache-2.0
//! Runs Lakekeeper next to the roles when Lake has no external catalog (P13.7 A1-D3, A1-D4,
//! A1-D7). `prepare` runs `lakekeeper migrate` to completion, spawns `lakekeeper serve` and waits
//! for its health; the `lakekeeper` role then restarts it with backoff and stops it last. A
//! Lakekeeper failure is logged and never stops a stair role.

pub(crate) mod loopback;
mod prepare;
#[cfg(test)]
mod tests;

use std::collections::VecDeque;
use std::convert::Infallible;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::time::Duration;

use stair_bridge::Secret;
use stair_rt::CancellationToken;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::process::{Child, Command};
use tokio::time::{Instant, sleep, timeout};

use crate::lake_config::Internal;
use crate::supervise::Supervisor;

pub(crate) use prepare::DEFAULT_KEY_FILE;
use prepare::{DatabaseError, KeyError, ensure_database, ensure_key};

pub(crate) const LISTEN_PORT: u16 = 8181;
const READ_POOL: &str = "3";
const WRITE_POOL: &str = "2";
const MIGRATE_LIMIT: Duration = Duration::from_secs(120);
const HEALTH_WAIT: Duration = Duration::from_secs(60);
const HEALTH_POLL: Duration = Duration::from_millis(500);
const HEALTH_REPLY_LIMIT: Duration = Duration::from_secs(2);
const BACKOFF_START: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(30);
const FAILURE_WINDOW: Duration = Duration::from_secs(5 * 60);
const FAILURES_BEFORE_GIVING_UP: usize = 10;
const STOP_GRACE: Duration = Duration::from_secs(10);

/// How to start Lakekeeper: the binary, where it listens, and the secrets it reads.
pub(crate) struct Launch {
    bin: PathBuf,
    listen: SocketAddr,
    pg_url: Secret<String>,
    encryption_key: Secret<String>,
}

/// A spawned `lakekeeper serve` the `lakekeeper` role takes over.
pub(crate) struct Running {
    launch: Launch,
    child: Child,
}

/// Why Lakekeeper cannot start; the roles run without it.
#[derive(Debug, thiserror::Error)]
pub(crate) enum Unavailable {
    #[error("`{0}` is not set")]
    NotSet(&'static str),
    #[error("the Lakekeeper database is not ready: {0}")]
    Database(#[from] DatabaseError),
    #[error("the Lakekeeper encryption key is not ready: {0}")]
    Key(#[from] KeyError),
    #[error("`lakekeeper migrate` failed: {0}")]
    Migrate(String),
}

/// How `supervise` ended.
#[derive(Debug, PartialEq, Eq)]
enum Ended {
    Stopped,
    GaveUp,
}

impl Launch {
    /// Ensures the Lakekeeper database and the encryption key (A1-D5), then names how to start it.
    pub(crate) async fn for_internal(internal: &Internal) -> Result<Self, Unavailable> {
        let pg_url = internal
            .lakekeeper_pg_url
            .clone()
            .ok_or(Unavailable::NotSet("STAIR_LAKEKEEPER_PG_URL"))?;
        ensure_database(&pg_url).await?;
        let key_file = internal
            .encryption_key_file
            .as_deref()
            .unwrap_or_else(|| Path::new(DEFAULT_KEY_FILE));
        let encryption_key = ensure_key(key_file)?;
        Ok(Self {
            bin: internal.lakekeeper_bin.clone(),
            listen: SocketAddr::from((Ipv4Addr::LOCALHOST, LISTEN_PORT)),
            pg_url,
            encryption_key,
        })
    }

    fn command(&self, subcommand: &str) -> Command {
        let url = self.pg_url.expose();
        let mut command = Command::new(&self.bin);
        command
            .arg(subcommand)
            .env("LAKEKEEPER__BIND_IP", self.listen.ip().to_string())
            .env("LAKEKEEPER__LISTEN_PORT", self.listen.port().to_string())
            .env("LAKEKEEPER__PG_DATABASE_URL_READ", url)
            .env("LAKEKEEPER__PG_DATABASE_URL_WRITE", url)
            .env(
                "LAKEKEEPER__PG_ENCRYPTION_KEY",
                self.encryption_key.expose(),
            )
            .env("LAKEKEEPER__PG_READ_POOL_CONNECTIONS", READ_POOL)
            .env("LAKEKEEPER__PG_WRITE_POOL_CONNECTIONS", WRITE_POOL)
            .env("LAKEKEEPER__AUTHZ_BACKEND", "allowall")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        command
    }

    /// Runs `lakekeeper migrate` and waits for it; its output joins the server log.
    async fn migrate(&self) -> Result<(), Unavailable> {
        let mut child = self
            .command("migrate")
            .spawn()
            .map_err(|err| Unavailable::Migrate(err.to_string()))?;
        forward_output(&mut child);
        let status = timeout(MIGRATE_LIMIT, child.wait())
            .await
            .map_err(|_| Unavailable::Migrate("no exit within the limit".to_owned()))?
            .map_err(|err| Unavailable::Migrate(err.to_string()))?;
        status
            .success()
            .then_some(())
            .ok_or_else(|| Unavailable::Migrate(status.to_string()))
    }

    fn serve(&self) -> std::io::Result<Child> {
        let mut child = self.command("serve").spawn()?;
        forward_output(&mut child);
        Ok(child)
    }

    /// Migrates, spawns `serve` and waits for its health. `None` when Lakekeeper cannot run;
    /// a `serve` that stays unhealthy is still supervised, because it may come up on a restart.
    pub(crate) async fn prepare(self) -> Option<Running> {
        if let Err(err) = self.migrate().await {
            tracing::error!(error = &err as &dyn std::error::Error, "Lake is degraded");
            return None;
        }
        let mut child = match self.serve() {
            Ok(child) => child,
            Err(err) => {
                tracing::error!(error = &err as &dyn std::error::Error, "Lake is degraded");
                return None;
            }
        };
        if !wait_healthy(self.listen, &mut child).await {
            tracing::error!("Lakekeeper is not healthy; Lake is degraded until it is");
        }
        Some(Running {
            launch: self,
            child,
        })
    }
}

/// Registers the `lakekeeper` role. It sits first in the supervisor, so it stops last.
pub(crate) fn start(roles: &mut Supervisor, running: Running) {
    roles.start("lakekeeper", move |stop| async move {
        let Running { launch, child } = running;
        if supervise(&launch, Some(child), &stop).await == Ended::GaveUp {
            // The roles keep serving; the process stays until the operator or the stop token ends it.
            stop.cancelled().await;
        }
        Ok::<(), Infallible>(())
    });
}

/// Keeps `serve` running: restarts after an exit with a backoff of 1 s doubling to 30 s, and gives
/// up after 10 failures within 5 minutes. On `stop` it terminates the child.
async fn supervise(launch: &Launch, mut current: Option<Child>, stop: &CancellationToken) -> Ended {
    let mut failures: VecDeque<Instant> = VecDeque::new();
    let mut delay = BACKOFF_START;
    loop {
        let exit = match current.take().map_or_else(|| launch.serve(), Ok) {
            Ok(mut child) => tokio::select! {
                () = stop.cancelled() => {
                    terminate(&mut child).await;
                    return Ended::Stopped;
                }
                status = child.wait() => describe_exit(status),
            },
            Err(err) => format!("spawn failed: {err}"),
        };
        let now = Instant::now();
        while failures
            .front()
            .is_some_and(|at| now - *at > FAILURE_WINDOW)
        {
            failures.pop_front();
        }
        if failures.is_empty() {
            delay = BACKOFF_START;
        }
        failures.push_back(now);
        tracing::warn!(exit, "Lakekeeper exited");
        if failures.len() >= FAILURES_BEFORE_GIVING_UP {
            tracing::error!(
                exit,
                "Lakekeeper keeps failing; Lake is degraded and not restarted"
            );
            return Ended::GaveUp;
        }
        tokio::select! {
            () = stop.cancelled() => return Ended::Stopped,
            () = sleep(delay) => {}
        }
        delay = (delay * 2).min(BACKOFF_MAX);
    }
}

fn describe_exit(status: std::io::Result<ExitStatus>) -> String {
    status.map_or_else(
        |err| format!("wait failed: {err}"),
        |status| status.to_string(),
    )
}

/// SIGTERM, then SIGKILL when the child is still there after the grace period.
async fn terminate(child: &mut Child) {
    if let Some(pid) = child.id().and_then(|pid| i32::try_from(pid).ok()) {
        // SAFETY: `kill` takes a pid and a signal number and touches no memory; the pid is our
        // own unreaped child, so it cannot name a recycled process.
        unsafe { libc::kill(pid, libc::SIGTERM) };
    }
    if timeout(STOP_GRACE, child.wait()).await.is_err() {
        tracing::warn!("Lakekeeper ignored SIGTERM; killing it");
        if let Err(err) = child.kill().await {
            tracing::error!(
                error = &err as &dyn std::error::Error,
                "cannot kill Lakekeeper"
            );
        }
    }
}

/// True once `GET /health` answers 200; false after the wait or when the child exits first.
async fn wait_healthy(listen: SocketAddr, child: &mut Child) -> bool {
    let polling = async {
        while !answers_200(listen, "/health").await {
            sleep(HEALTH_POLL).await;
        }
    };
    tokio::select! {
        outcome = timeout(HEALTH_WAIT, polling) => outcome.is_ok(),
        _ = child.wait() => false,
    }
}

/// True when `GET path` on `listen` answers 200 within the reply limit.
pub(crate) async fn answers_200(listen: SocketAddr, path: &str) -> bool {
    let ask = async {
        let mut stream = TcpStream::connect(listen).await.ok()?;
        let request = format!("GET {path} HTTP/1.0\r\nHost: {listen}\r\n\r\n");
        stream.write_all(request.as_bytes()).await.ok()?;
        let mut reply = String::new();
        stream.read_to_string(&mut reply).await.ok()?;
        reply
            .lines()
            .next()
            .map(|status| status.split(' ').nth(1) == Some("200"))
    };
    timeout(HEALTH_REPLY_LIMIT, ask)
        .await
        .ok()
        .flatten()
        .unwrap_or(false)
}

/// Sends each output line of the child into the server log with `role=lakekeeper`.
fn forward_output(child: &mut Child) {
    if let Some(stdout) = child.stdout.take() {
        forward(stdout, false);
    }
    if let Some(stderr) = child.stderr.take() {
        forward(stderr, true);
    }
}

fn forward(stream: impl AsyncRead + Unpin + Send + 'static, is_stderr: bool) {
    tokio::spawn(async move {
        let mut lines = BufReader::new(stream).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            if is_stderr {
                tracing::warn!(role = "lakekeeper", "{line}");
            } else {
                tracing::info!(role = "lakekeeper", "{line}");
            }
        }
    });
}
