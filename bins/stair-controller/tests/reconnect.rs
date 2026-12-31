// SPDX-License-Identifier: Apache-2.0
//! Resilience R2 live rows RV6, RV7, RV8 and RV11: a controller that loses
//! its catalog lock session, or finds the catalog down or the lock held,
//! stops serving, connects again with backoff, takes a new fence epoch and
//! serves, without the process exiting.
//!
//! Needs a disposable Postgres 16+, never production data:
//! `STAIR_CATALOG_TEST_POSTGRES_URL=postgres://...`. Run one test at a time
//! (`--test-threads 1`): they share the catalog's advisory lock. Every proxy
//! binds loopback.
//!
//! Set `STAIR_METRICS_LISTEN=off`: each controller binds the metrics port, and
//! one test starts two controllers in this process.

#[path = "../../../crates/stair-catalog/tests/support/hold_proxy.rs"]
mod hold_proxy;

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use hold_proxy::{HoldProxy, upstream_of};
use sqlx::{Connection, PgConnection};
use stair_bridge::{CONTROL_TOKEN_TABLE_API, CONTROL_TOKEN_WORKER, SecretSource};
use stair_catalog::{CatalogStoreBackend, CatalogUrl};
use stair_control::pb::control::stair_control_server::SERVICE_NAME;
use stair_controller::{BootError, Config, run};
use stair_rt::CancellationToken;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep, timeout};
use tonic::transport::Endpoint;
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;

const URL_VAR: &str = "STAIR_CATALOG_TEST_POSTGRES_URL";
/// The catalog advisory lock key, split as `pg_locks` shows a bigint key.
const LOCK_CLASSID: i64 = 0x434f;
const LOCK_OBJID: i64 = 0x534d_4f53;
const POLL: Duration = Duration::from_millis(100);

fn url() -> String {
    std::env::var(URL_VAR).unwrap_or_else(|_| panic!("blocked: {URL_VAR} is not set"))
}

struct Controller {
    listen: SocketAddr,
    shutdown: CancellationToken,
    task: JoinHandle<Result<(), BootError>>,
}

impl Controller {
    fn start(catalog_url: &str) -> Self {
        let listen = free_loopback();
        let catalog = CatalogStoreBackend::Sql {
            url: CatalogUrl::parse(catalog_url).expect("catalog url"),
        };
        let mut config = Config::new(catalog, listen);
        config.secrets = control_secrets();
        config.discovery_enabled = false;
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(run(config, shutdown.clone()));
        Self {
            listen,
            shutdown,
            task,
        }
    }

    /// The health of `service`, or `None` while nothing answers on the port.
    async fn health(&self, service: &str) -> Option<i32> {
        let endpoint = Endpoint::from_shared(format!("http://{}", self.listen))
            .expect("endpoint")
            .connect_timeout(Duration::from_millis(500))
            .timeout(Duration::from_secs(1));
        let channel = endpoint.connect().await.ok()?;
        let response = HealthClient::new(channel)
            .check(tonic_health::pb::HealthCheckRequest {
                service: service.to_owned(),
            })
            .await
            .ok()?;
        Some(response.into_inner().status)
    }

    /// Whether this controller leads.
    async fn serving(&self) -> bool {
        self.health(SERVICE_NAME).await == Some(ServingStatus::Serving as i32)
    }

    /// Healthy and not leading, as a waiting controller answers (P13.11 D2).
    async fn waits(&self) -> bool {
        self.health("").await == Some(ServingStatus::Serving as i32)
            && self.health(SERVICE_NAME).await == Some(ServingStatus::NotServing as i32)
    }

    /// Wait until it serves; how long that took.
    async fn serves_within(&self, limit: Duration, label: &str) -> Duration {
        let start = Instant::now();
        loop {
            assert!(!self.task.is_finished(), "{label}: run ended");
            if self.serving().await {
                return start.elapsed();
            }
            assert!(
                start.elapsed() < limit,
                "{label}: not serving after {limit:?}"
            );
            sleep(POLL).await;
        }
    }

    async fn stop(self) {
        self.shutdown.cancel();
        timeout(Duration::from_secs(30), self.task)
            .await
            .expect("shutdown joins")
            .expect("no panic")
            .expect("shutdown is clean");
    }
}

async fn admin() -> PgConnection {
    PgConnection::connect(&url())
        .await
        .expect("admin connection")
}

async fn epoch(admin: &mut PgConnection) -> i64 {
    sqlx::query_scalar("SELECT epoch FROM owner_fence WHERE id = 1")
        .fetch_one(admin)
        .await
        .expect("owner_fence")
}

/// The backend holding the catalog advisory lock, if any.
async fn lock_holder(admin: &mut PgConnection) -> Option<i32> {
    sqlx::query_scalar(
        "SELECT pid FROM pg_locks WHERE locktype = 'advisory' AND granted \
         AND classid::bigint = $1 AND objid::bigint = $2",
    )
    .bind(LOCK_CLASSID)
    .bind(LOCK_OBJID)
    .fetch_optional(admin)
    .await
    .expect("pg_locks")
}

async fn terminate(admin: &mut PgConnection, pid: i32) {
    let done: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
        .bind(pid)
        .fetch_one(admin)
        .await
        .expect("pg_terminate_backend");
    assert!(done, "backend {pid} was not terminated");
}

async fn wait_for_holder(admin: &mut PgConnection) -> i32 {
    let start = Instant::now();
    loop {
        if let Some(pid) = lock_holder(admin).await {
            return pid;
        }
        assert!(start.elapsed() < Duration::from_secs(30), "no lock holder");
        sleep(POLL).await;
    }
}

/// RV6: the lock session is terminated under a serving controller. It stops
/// serving, reconnects under a higher epoch and serves again within 10 s,
/// and `run` does not return.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a disposable Postgres (STAIR_CATALOG_TEST_POSTGRES_URL)"]
async fn reconnect_after_the_lock_session_is_terminated() {
    let mut admin = admin().await;
    let controller = Controller::start(&url());
    controller
        .serves_within(Duration::from_secs(30), "first boot")
        .await;
    let before = epoch(&mut admin).await;
    let holder = wait_for_holder(&mut admin).await;

    terminate(&mut admin, holder).await;
    let start = Instant::now();
    // The old listener may still answer for a moment; the new epoch is taken
    // only by the reconnect, so wait for it first.
    while epoch(&mut admin).await <= before {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "epoch did not rise"
        );
        sleep(POLL).await;
    }
    controller
        .serves_within(
            Duration::from_secs(10).saturating_sub(start.elapsed()),
            "under the new epoch",
        )
        .await;
    let took = start.elapsed();
    let now_holder = wait_for_holder(&mut admin).await;
    assert_ne!(
        now_holder, holder,
        "the terminated session still holds the lock"
    );
    eprintln!("RV6: serving again within {took:?}");
    controller.stop().await;
}

/// RV7: the catalog port refuses connections for 5 s at boot. The controller
/// retries and serves within 10 s of the catalog becoming reachable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a disposable Postgres (STAIR_CATALOG_TEST_POSTGRES_URL)"]
async fn reconnect_when_the_catalog_refuses_then_comes_back() {
    let url = url();
    let upstream = upstream_of(&url).await;
    let port = free_loopback();
    let routed = route_to(&url, port);
    let controller = Controller::start(&routed);

    sleep(Duration::from_secs(5)).await;
    assert!(
        !controller.task.is_finished(),
        "run ended while the catalog refused"
    );
    assert!(controller.waits().await, "led without a catalog");

    let _proxy = HoldProxy::start_at(port, upstream).await;
    let took = controller
        .serves_within(Duration::from_secs(10), "after the catalog came back")
        .await;
    eprintln!("RV7: serving within {took:?} of the catalog coming back");
    controller.stop().await;
}

/// RV8: the lock connection goes silent (held, not closed) while new
/// connections get through. R1's probe gives up within its 5 s deadline; the
/// controller reconnects and waits for the lock, which Postgres frees by
/// itself: the lock session may be idle for 10 s only (P13.11 D1).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a disposable Postgres (STAIR_CATALOG_TEST_POSTGRES_URL)"]
async fn reconnect_after_the_lock_connection_goes_silent() {
    let url = url();
    let mut admin = admin().await;
    let proxy = HoldProxy::start(upstream_of(&url).await).await;
    let controller = Controller::start(&proxy.route(&url));
    controller
        .serves_within(Duration::from_secs(30), "first boot")
        .await;
    let before = epoch(&mut admin).await;
    let orphan = wait_for_holder(&mut admin).await;

    proxy.hold_existing();
    let held_at = Instant::now();
    // R1's probe deadline is 5 s; by 8 s the controller has stopped serving
    // and waits for the lock the orphan still holds (RG-1).
    sleep(Duration::from_secs(8)).await;
    assert!(!controller.task.is_finished(), "run ended");
    assert!(
        controller.waits().await,
        "still leading 8 s into a silent lock connection"
    );
    while epoch(&mut admin).await <= before {
        assert!(
            held_at.elapsed() < Duration::from_secs(30),
            "no new epoch within 30 s"
        );
        sleep(POLL).await;
    }
    controller
        .serves_within(
            Duration::from_secs(30).saturating_sub(held_at.elapsed()),
            "after the silent lock connection",
        )
        .await;
    assert_ne!(
        wait_for_holder(&mut admin).await,
        orphan,
        "the silent session still holds the lock"
    );
    eprintln!(
        "RV8: serving under a new epoch {:?} after the hold",
        held_at.elapsed()
    );
    proxy.release();
    controller.stop().await;
}

/// RV11: a second controller finds the lock held. It waits, does not serve,
/// warns once, and serves within 10 s after the first stops.
#[tokio::test(flavor = "current_thread")]
#[ignore = "needs a disposable Postgres (STAIR_CATALOG_TEST_POSTGRES_URL)"]
async fn reconnect_a_second_controller_waits_for_the_held_lock() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let _log =
        tracing::dispatcher::set_default(&tracing::Dispatch::new(Capture(Arc::clone(&events))));
    let url = url();
    let first = Controller::start(&url);
    first
        .serves_within(Duration::from_secs(30), "first controller")
        .await;

    let second = Controller::start(&url);
    sleep(Duration::from_secs(5)).await;
    assert!(!second.task.is_finished(), "the second controller exited");
    assert!(second.waits().await, "the second controller leads");
    let warned = |events: &Mutex<Vec<String>>| {
        events
            .lock()
            .expect("lock")
            .iter()
            .filter(|line| line.contains("advisory lock is held"))
            .count()
    };
    assert_eq!(warned(&events), 1, "{:?}", events.lock().expect("lock"));

    first.stop().await;
    let took = second
        .serves_within(Duration::from_secs(10), "after the first stopped")
        .await;
    eprintln!("RV11: second controller serving {took:?} after the first stopped");
    for line in events.lock().expect("lock").iter() {
        assert!(!line.contains(&url), "the catalog URL was logged: {line}");
    }
    second.stop().await;
}

fn route_to(url: &str, to: SocketAddr) -> String {
    let options: sqlx::postgres::PgConnectOptions = url.parse().expect("postgres url");
    let (host, port) = (options.get_host().to_owned(), options.get_port());
    let from = format!("{host}:{port}");
    if url.contains(&from) {
        url.replacen(&from, &to.to_string(), 1)
    } else {
        url.replacen(&host, &to.to_string(), 1)
    }
}

/// Probe a free loopback port and release it.
fn free_loopback() -> SocketAddr {
    std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|probe| probe.local_addr())
        .expect("a loopback port is available")
}

/// The control-plane secrets a controller boots from (P12.44 D8, D9).
fn control_secrets() -> SecretSource {
    static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "stair-reconnect-secrets-{}-{n}",
        std::process::id()
    ));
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
    SecretSource::with_root(dir)
}

/// Records each event's fields as one line.
struct Capture(Arc<Mutex<Vec<String>>>);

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
        self.0.lock().expect("lock").push(line.0);
    }

    fn enter(&self, _: &tracing::span::Id) {}

    fn exit(&self, _: &tracing::span::Id) {}
}
