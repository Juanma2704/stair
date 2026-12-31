// SPDX-License-Identifier: Apache-2.0
//! Live-pair smoke of the two product binaries (`PHASE1_P1.5_WORKER_HOST.md`
//! §14 ticket 5; `target-architecture.md` §8 step 4).
//!
//! Spawns `stair-controller` and the `worker` role of `stair-server` as OS
//! processes, so the membership → stream → apply path runs without this crate
//! listing either in `[dev-dependencies]`. Both are sibling executables in the
//! target directory, built by this test (P12.46 PD4: there is no standalone
//! worker binary).
//!
//! P1.4's `RenderingPlanner` does not probe an empty catalog (that was
//! `EmptyPlanner`). The idle pair is: register, activate, heartbeat, Init
//! handshake, nothing assigned. `ApplyPipeline` is what first reaches
//! `HostCore::apply`. The product worker registers Sink and Batch.

use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use stair_bridge::{CONTROL_TOKEN_TABLE_API, CONTROL_TOKEN_WORKER};
use tokio::time::{Instant, timeout};
use tonic::transport::{Channel, Endpoint};
use tonic_health::pb::HealthCheckRequest;
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;

const PATIENCE: Duration = Duration::from_secs(15);
const POLL: Duration = Duration::from_millis(25);
const HEARTBEAT_MS: u64 = 200;

#[tokio::test]
async fn real_binaries_register_activate_heartbeat_then_apply() {
    let controller_listen = free_loopback();
    let worker_listen = free_loopback();
    let secrets = control_secrets();
    let secrets_dir = secrets.to_string_lossy().into_owned();

    let mut controller = BinProcess::spawn(
        "stair-controller",
        &built("stair-controller"),
        &[],
        &[
            ("STAIR_CATALOG_URL", "sqlite::memory:"),
            ("STAIR_DEPLOYMENT", "dev"),
            ("STAIR_AUTH_MODE", "off"),
            ("STAIR_CONTROL_LISTEN", &controller_listen.to_string()),
            ("STAIR_HEARTBEAT_INTERVAL_MILLIS", &HEARTBEAT_MS.to_string()),
            ("STAIR_RECONCILE_TICK_MILLIS", "50"),
            ("STAIR_SECRETS_DIR", &secrets_dir),
            ("RUST_LOG", "info"),
        ],
    );
    wait_serving(controller_listen).await;
    controller.assert_alive();

    let mut worker = BinProcess::spawn(
        "stair-server worker",
        &built("stair-server"),
        &["worker"],
        &[
            ("STAIR_DEPLOYMENT", "dev"),
            ("STAIR_AUTH_MODE", "off"),
            (
                "STAIR_CONTROLLER_ADDR",
                &format!("http://{controller_listen}"),
            ),
            ("STAIR_WORKER_LISTEN", &worker_listen.to_string()),
            ("STAIR_SECRETS_DIR", &secrets_dir),
            ("RUST_LOG", "info"),
        ],
    );
    wait_serving(worker_listen).await;
    wait_log(&mut worker, "stair-worker registered").await;

    wait_log(&mut controller, "control stream established").await;
    controller.assert_alive();
    worker.assert_alive();

    tokio::time::sleep(Duration::from_millis(HEARTBEAT_MS * 2)).await;
    controller.assert_alive();
    worker.assert_alive();
    assert!(
        !worker.log_contains("heartbeat failed"),
        "heartbeats must succeed once the worker is registered:\n{}",
        worker.log(),
    );
    assert!(
        !controller.log_contains("pushed desired set"),
        "an empty catalog must not invent assignments:\n{}",
        controller.log(),
    );

    wait_log(&mut worker, "sink and batch factories active").await;
    assert!(
        !worker.log_contains("no task kinds registered"),
        "the product worker must register Sink and Batch, not a stub:\n{}",
        worker.log(),
    );
}

/// V29: a worker started 20 s before any controller leads does not exit, and it registers with
/// the second controller of its list after the lead moves there.
#[tokio::test]
async fn p1311_a_worker_started_before_any_controller_registers_and_follows_the_lead() {
    let first_listen = free_loopback();
    let second_listen = free_loopback();
    let worker_listen = free_loopback();
    let secrets = control_secrets();
    let secrets_dir = secrets.to_string_lossy().into_owned();

    let mut worker = BinProcess::spawn(
        "stair-server worker",
        &built("stair-server"),
        &["worker"],
        &[
            ("STAIR_DEPLOYMENT", "dev"),
            ("STAIR_AUTH_MODE", "off"),
            (
                "STAIR_CONTROLLER_ADDR",
                &format!("{first_listen},{second_listen}"),
            ),
            ("STAIR_WORKER_LISTEN", &worker_listen.to_string()),
            // The other test here runs beside this one, and a taken port stops a process.
            ("STAIR_METRICS_LISTEN", "127.0.0.1:0"),
            ("STAIR_SECRETS_DIR", &secrets_dir),
        ],
    );
    let controller = |listen: SocketAddr| {
        BinProcess::spawn(
            "stair-controller",
            &built("stair-controller"),
            &[],
            &[
                ("STAIR_CATALOG_URL", "sqlite::memory:"),
                ("STAIR_DEPLOYMENT", "dev"),
                ("STAIR_AUTH_MODE", "off"),
                ("STAIR_CONTROL_LISTEN", &listen.to_string()),
                ("STAIR_METRICS_LISTEN", "127.0.0.1:0"),
                ("STAIR_HEARTBEAT_INTERVAL_MILLIS", &HEARTBEAT_MS.to_string()),
                ("STAIR_SECRETS_DIR", &secrets_dir),
            ],
        )
    };

    tokio::time::sleep(Duration::from_secs(20)).await;
    worker.assert_alive();

    let mut first = controller(first_listen);
    wait_serving(first_listen).await;
    first.assert_alive();
    wait_log(&mut worker, "stair-worker registered").await;
    drop(first);

    let mut second = controller(second_listen);
    wait_log(&mut worker, "heartbeat NOT_FOUND; re-registering").await;
    wait_log(&mut second, "control stream established").await;
    worker.assert_alive();
}

/// V35: a worker that listens on all addresses registers the host its setting names.
#[tokio::test]
async fn p1311_a_worker_registers_the_advertised_host_of_its_setting() {
    let controller_listen = free_loopback();
    let worker_listen = SocketAddr::from(([0, 0, 0, 0], free_loopback().port()));
    let secrets = control_secrets();
    let secrets_dir = secrets.to_string_lossy().into_owned();

    let mut controller = BinProcess::spawn(
        "stair-controller",
        &built("stair-controller"),
        &[],
        &[
            ("STAIR_CATALOG_URL", "sqlite::memory:"),
            ("STAIR_DEPLOYMENT", "dev"),
            ("STAIR_AUTH_MODE", "off"),
            ("STAIR_CONTROL_LISTEN", &controller_listen.to_string()),
            ("STAIR_METRICS_LISTEN", "127.0.0.1:0"),
            ("STAIR_SECRETS_DIR", &secrets_dir),
        ],
    );
    wait_serving(controller_listen).await;

    let mut worker = BinProcess::spawn(
        "stair-server worker",
        &built("stair-server"),
        &["worker"],
        &[
            ("STAIR_DEPLOYMENT", "dev"),
            ("STAIR_AUTH_MODE", "off"),
            ("STAIR_CONTROLLER_ADDR", &controller_listen.to_string()),
            ("STAIR_WORKER_LISTEN", &worker_listen.to_string()),
            ("STAIR_WORKER_ADVERTISE_HOST", "localhost"),
            ("STAIR_METRICS_LISTEN", "127.0.0.1:0"),
            ("STAIR_SECRETS_DIR", &secrets_dir),
        ],
    );

    // The controller dials the registered host, so the stream stands only if it was `localhost`.
    wait_log(
        &mut controller,
        &format!("localhost:{}", worker_listen.port()),
    )
    .await;
    wait_log(&mut controller, "control stream established").await;
    worker.assert_alive();
}

/// The secrets both processes boot from (P12.44 D8, D9): the controller's credential key and
/// two bootstrap tokens, and the worker's token, which is the controller's worker token.
fn control_secrets() -> PathBuf {
    let dir = std::env::temp_dir().join(format!("stair-live-pair-secrets-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("secrets dir");
    for (name, value) in [
        (
            "credential-key",
            "WUVMTE9XIFNVQk1BUklORVlFTExPVyBTVUJNQVJJTkU=",
        ),
        (CONTROL_TOKEN_WORKER, "worker-token"),
        (CONTROL_TOKEN_TABLE_API, "table-api-token"),
    ] {
        std::fs::write(dir.join(name), value).expect("secret file");
    }
    dir
}

struct BinProcess {
    name: &'static str,
    child: Child,
    log: Arc<Mutex<String>>,
}

impl BinProcess {
    fn spawn(name: &'static str, bin: &Path, args: &[&str], env: &[(&str, &str)]) -> Self {
        let mut cmd = Command::new(bin);
        cmd.args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .env("RUST_LOG", "info");
        for (key, value) in env {
            cmd.env(key, value);
        }

        let mut child = cmd
            .spawn()
            .unwrap_or_else(|err| panic!("spawn {name} ({}): {err}", bin.display()));

        let log = Arc::new(Mutex::new(String::new()));
        drain(child.stdout.take(), Arc::clone(&log));
        drain(child.stderr.take(), Arc::clone(&log));

        Self { name, child, log }
    }

    fn assert_alive(&mut self) {
        if let Some(status) = self
            .child
            .try_wait()
            .unwrap_or_else(|err| panic!("wait {}: {err}", self.name))
        {
            panic!("{} exited {status}:\n{}", self.name, self.log());
        }
    }

    fn log(&self) -> String {
        self.log
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .clone()
    }

    fn log_contains(&self, needle: &str) -> bool {
        self.log().contains(needle)
    }
}

impl Drop for BinProcess {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn drain(pipe: Option<impl std::io::Read + Send + 'static>, log: Arc<Mutex<String>>) {
    let Some(pipe) = pipe else {
        return;
    };
    std::thread::spawn(move || {
        let reader = BufReader::new(pipe);
        for line in reader.lines() {
            let Ok(line) = line else {
                break;
            };
            let mut buf = log.lock().unwrap_or_else(|err| err.into_inner());
            buf.push_str(&line);
            buf.push('\n');
        }
    });
}

async fn wait_log(proc: &mut BinProcess, needle: &str) {
    let deadline = Instant::now() + PATIENCE;
    while Instant::now() < deadline {
        proc.assert_alive();
        if proc.log_contains(needle) {
            return;
        }
        tokio::time::sleep(POLL).await;
    }
    panic!(
        "timed out waiting for {needle:?} in {}:\n{}",
        proc.name,
        proc.log()
    );
}

async fn wait_serving(addr: SocketAddr) {
    let channel = connect(addr).await;
    let deadline = Instant::now() + PATIENCE;
    while Instant::now() < deadline {
        if let Ok(response) = HealthClient::new(channel.clone())
            .check(HealthCheckRequest {
                service: String::new(),
            })
            .await
            && response.into_inner().status == i32::from(ServingStatus::Serving)
        {
            return;
        }
        tokio::time::sleep(POLL).await;
    }
    panic!("timed out waiting for health SERVING on {addr}");
}

async fn connect(addr: SocketAddr) -> Channel {
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).expect("a valid http uri");
    timeout(PATIENCE, async {
        loop {
            if let Ok(channel) = endpoint.connect().await {
                return channel;
            }
            tokio::time::sleep(POLL).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("nothing accepted connections on {addr}"))
}

fn free_loopback() -> SocketAddr {
    std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|probe| probe.local_addr())
        .expect("a loopback port is available")
}

/// The `package`'s binary, built in the profile and target directory of this test.
fn built(package: &str) -> PathBuf {
    let test = std::env::current_exe().expect("the path of this test");
    // Cargo puts a test binary under `target/<profile>/deps/` or, newer, `target/<profile>/build/`.
    let dir = test
        .ancestors()
        .find(|dir| dir.ends_with("deps") || dir.ends_with("build"))
        .and_then(Path::parent)
        .expect("a test runs under target/<profile>");
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../Cargo.toml");
    let mut cmd = Command::new(cargo);
    cmd.args(["build", "-p", package, "--bin", package, "--manifest-path"])
        .arg(&manifest);
    if dir.ends_with("release") {
        cmd.arg("--release");
    }
    let status = cmd.status().expect("cargo build");
    assert!(
        status.success(),
        "failed to build {package} for the live-pair test"
    );
    let path = dir.join(package);
    assert!(path.is_file(), "{package} missing at {}", path.display());
    path
}
