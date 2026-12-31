// SPDX-License-Identifier: Apache-2.0
//! The supervisor against a fake Lakekeeper: a shell script that logs what it is asked to do.
//! Never a real Lakekeeper and never a bootstrap call.

use std::fs;
use std::io;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::*;

/// A temp directory holding the fake binary and its `log` file.
struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("stair-sidecar-{name}-{}", std::process::id()));
        fs::create_dir_all(&dir).expect("scratch dir");
        Self(dir)
    }

    fn path(&self, file: &str) -> PathBuf {
        self.0.join(file)
    }

    /// A fake `lakekeeper` whose body is `script`; `$LOG` names the log file.
    fn fake(&self, script: &str) -> PathBuf {
        let bin = self.path("lakekeeper");
        let body = format!("#!/bin/sh\nLOG={}\n{script}\n", self.path("log").display());
        fs::write(&bin, body).expect("write fake");
        fs::set_permissions(&bin, fs::Permissions::from_mode(0o755)).expect("chmod fake");
        bin
    }

    fn lines(&self) -> Vec<String> {
        fs::read_to_string(self.path("log"))
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect()
    }

    async fn wait_for_line(&self, line: &str) {
        for _ in 0..100 {
            if self.lines().iter().any(|seen| seen == line) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("no `{line}` in {:?}", self.lines());
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn launch(bin: PathBuf, listen: SocketAddr) -> Launch {
    Launch {
        bin,
        listen,
        pg_url: Secret::new("postgres://stair@db/stair_lakekeeper".to_owned()),
        encryption_key: Secret::new("test-key".to_owned()),
    }
}

/// Answers every request with `200`, like Lakekeeper's `/health`.
async fn health_server() -> SocketAddr {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            // Read the request first: closing with it unread would reset the connection.
            let _ = stream.read(&mut [0; 512]).await;
            let _ = stream.write_all(b"HTTP/1.0 200 OK\r\n\r\n").await;
        }
    });
    addr
}

fn silent_addr() -> SocketAddr {
    SocketAddr::from((Ipv4Addr::LOCALHOST, 9))
}

/// SC-V5.
#[tokio::test]
async fn sidecar_migrate_failure_never_spawns_serve() {
    let scratch = Scratch::new("migrate");
    let bin = scratch.fake(
        r#"echo "$1" >> "$LOG"
[ "$1" = migrate ] && exit 1
sleep 5"#,
    );

    let running = launch(bin, silent_addr()).prepare().await;

    assert!(running.is_none());
    assert_eq!(scratch.lines(), ["migrate"]);
}

/// SC-V9: the child binds loopback whatever the operator's environment says.
#[tokio::test]
async fn sidecar_child_env_binds_loopback_with_allowall_and_small_pools() {
    let scratch = Scratch::new("env");
    let bin = scratch.fake(
        r#"echo "$LAKEKEEPER__BIND_IP $LAKEKEEPER__LISTEN_PORT $LAKEKEEPER__AUTHZ_BACKEND $LAKEKEEPER__PG_READ_POOL_CONNECTIONS $LAKEKEEPER__PG_WRITE_POOL_CONNECTIONS" >> "$LOG""#,
    );
    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, LISTEN_PORT));

    launch(bin, addr).migrate().await.expect("migrate");

    assert_eq!(scratch.lines(), ["127.0.0.1 8181 allowall 3 2"]);
}

/// SC-V6: 10 failures in a row, delays 1 s doubling to 30 s, then no restart.
#[tokio::test(start_paused = true)]
async fn sidecar_gives_up_after_ten_failures_with_doubling_backoff() {
    let scratch = Scratch::new("backoff");
    let bin = scratch.fake(r#"echo serve >> "$LOG"; exit 1"#);
    let started = Instant::now();

    let ended = supervise(&launch(bin, silent_addr()), None, &CancellationToken::new()).await;

    assert_eq!(ended, Ended::GaveUp);
    assert_eq!(scratch.lines().len(), FAILURES_BEFORE_GIVING_UP);
    // 1 + 2 + 4 + 8 + 16, then four waits at the 30 s cap.
    assert_eq!(started.elapsed(), Duration::from_secs(151));
}

fn start_controller_fake(roles: &mut Supervisor, stopped: &Arc<AtomicBool>, log: Option<PathBuf>) {
    let stopped = Arc::clone(stopped);
    roles.start("controller", move |stop| async move {
        stop.cancelled().await;
        if let Some(log) = log {
            tokio::time::sleep(Duration::from_millis(100)).await;
            append(&log, "controller").expect("log controller");
        }
        stopped.store(true, Ordering::SeqCst);
        Ok::<(), Infallible>(())
    });
}

fn append(log: &Path, line: &str) -> io::Result<()> {
    use std::io::Write;
    let mut file = fs::OpenOptions::new().create(true).append(true).open(log)?;
    writeln!(file, "{line}")
}

/// SC-V7: a Lakekeeper that keeps crashing never stops the controller or the process.
#[tokio::test]
async fn sidecar_crash_leaves_the_stair_roles_running() {
    let scratch = Scratch::new("crash");
    let bin = scratch.fake(r#"[ "$1" = serve ] && { echo serve >> "$LOG"; exit 1; }; exit 0"#);
    let running = launch(bin, health_server().await)
        .prepare()
        .await
        .expect("prepared");
    let controller_stopped = Arc::new(AtomicBool::new(false));
    let mut roles = Supervisor::new();
    start(&mut roles, running);
    start_controller_fake(&mut roles, &controller_stopped, None);
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(roles.run(shutdown.clone()));

    // The first restart comes after the 1 s backoff.
    scratch.wait_for_line("serve").await;
    tokio::time::sleep(Duration::from_millis(1500)).await;

    assert!(scratch.lines().len() >= 2, "Lakekeeper was not restarted");
    assert!(!run.is_finished(), "a Lakekeeper crash ended the process");
    assert!(!controller_stopped.load(Ordering::SeqCst));
    shutdown.cancel();
    assert!(run.await.expect("join").is_ok());
}

/// SC-V8: the controller stops first; Lakekeeper then gets SIGTERM and exits on its own.
#[tokio::test]
async fn sidecar_stops_after_the_controller_with_sigterm() {
    let scratch = Scratch::new("stop");
    let bin = scratch.fake(
        r#"[ "$1" = serve ] || exit 0
trap 'echo term >> "$LOG"; exit 0' TERM
echo serve >> "$LOG"
while :; do sleep 0.05; done"#,
    );
    let running = launch(bin, health_server().await)
        .prepare()
        .await
        .expect("prepared");
    let controller_stopped = Arc::new(AtomicBool::new(false));
    let mut roles = Supervisor::new();
    start(&mut roles, running);
    start_controller_fake(&mut roles, &controller_stopped, Some(scratch.path("log")));
    scratch.wait_for_line("serve").await;
    let shutdown = CancellationToken::new();
    shutdown.cancel();

    let began = Instant::now();
    assert!(roles.run(shutdown).await.is_ok());

    assert_eq!(scratch.lines(), ["serve", "controller", "term"]);
    assert!(began.elapsed() < STOP_GRACE, "Lakekeeper needed a SIGKILL");
}

#[derive(Clone, Default)]
struct LogBuf(Arc<Mutex<Vec<u8>>>);

impl io::Write for LogBuf {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().expect("log buffer").extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn sidecar_forwards_stdout_and_stderr_lines_with_the_lakekeeper_role() {
    let scratch = Scratch::new("forward");
    let bin = scratch.fake("echo out-line; echo err-line >&2");
    let buf = LogBuf::default();
    let writer = buf.clone();
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish(),
    );

    launch(bin, silent_addr()).migrate().await.expect("migrate");
    tokio::time::sleep(Duration::from_millis(200)).await;

    let logged = String::from_utf8(buf.0.lock().expect("log buffer").clone()).expect("utf8");
    let out = logged
        .lines()
        .find(|line| line.contains("out-line"))
        .expect("stdout line");
    let err = logged
        .lines()
        .find(|line| line.contains("err-line"))
        .expect("stderr line");
    assert!(out.contains("INFO") && out.contains("lakekeeper"), "{out}");
    assert!(err.contains("WARN") && err.contains("lakekeeper"), "{err}");
}
