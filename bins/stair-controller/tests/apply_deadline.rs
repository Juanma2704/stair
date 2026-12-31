// SPDX-License-Identifier: Apache-2.0
//! A3-D3 outcome line (BU-V4, the Transient half of BU-V5) over the wire, and an apply that
//! meets a held table (P12.48 V25).

use std::fmt::Write as _;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sqlx::{Connection, PgConnection};
use stair_bridge::table_sql::Statement;
use stair_bridge::{
    CONTROL_TOKEN_TABLE_API, CONTROL_TOKEN_WORKER, LakeLogKind, PgConfig, PgSession, SecretName,
    SecretSource, SslMode,
};
use stair_catalog::{
    CatalogStoreBackend, CatalogUrl, DeployId, DeployResult, DeployState, Deploys, SqlJobSpecStore,
    StoreOptions, TableId,
};
use stair_control::pb::control::stair_control_server::SERVICE_NAME;
use stair_control::pb::org::stair_org_client::StairOrgClient;
use stair_control::pb::org::{ApplyOrgDocumentRequest, GetOrgDocumentRequest};
use stair_controller::config::{OrgDbAdmin, PasswordMode};
use stair_controller::{
    Config, Deployment, InstallError, NoInstallHook, OrgConfig, OrgInstallHook, OrgInstallPlan,
    Tenancy, run_with,
};
use stair_rt::CancellationToken;
use tokio::time::{Instant, sleep, timeout};
use tonic::Request;
use tonic::transport::Endpoint;
use tonic_health::pb::HealthCheckRequest;
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata, Subscriber};

/// A declared table and a parse table whose `encrypt_key` starts with `stair_demo`, so only
/// that org passes the apply's key-prefix refusal (P6.1 PA-P61-3).
const DEMO: &str = r#"{
    "sources": {"cnc": {"type": "kafka", "streams": [{"name": "note"}]}},
    "tables": {"piece_done": {"kind": "lake", "write": "append_only", "columns": [
        {"name": "machine_id", "type": "text", "nullable": false}
    ]}},
    "stream": {"workflows": [{"name": "parse_cnc", "tables": [{
        "name": "secret_note", "operation": "parse", "from": "cnc_note",
        "parse_model": {"fields": [
            {"name": "ts", "path": "timestamp", "ty": "UnixMs"},
            {"name": "note", "path": "value", "ty": "Str", "encrypt_key": "stair_demo_field_dek"}
        ]},
        "upsert_constraints": ["ts"]
    }]}]}
}"#;

/// Every event at `WARN` or above, as `level field=value ...`.
#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<String>>>);

struct Fields(String);

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        let _ = write!(self.0, " {}={value:?}", field.name());
    }
}

impl Subscriber for Captured {
    fn enabled(&self, meta: &Metadata<'_>) -> bool {
        *meta.level() <= Level::WARN
    }
    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn event(&self, event: &Event<'_>) {
        let mut fields = Fields(String::new());
        event.record(&mut fields);
        self.0.lock().unwrap().push(fields.0);
    }
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

const PG_PASSWORD: &str = "hunter2-do-not-log";

fn free_loopback() -> std::net::SocketAddr {
    std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|probe| probe.local_addr())
        .expect("a loopback port is available")
}

type Boot = tokio::task::JoinHandle<Result<(), stair_controller::BootError>>;

/// A config with an org listener and an org Postgres at `pg_user@pg_addr`.
fn org_pg_config(
    pg_addr: std::net::SocketAddr,
    pg_user: &str,
    pg_password_secret: &str,
    catalog: CatalogStoreBackend,
) -> (std::net::SocketAddr, Config) {
    let dir = std::env::temp_dir().join(format!("stair-apply-log-{}", std::process::id()));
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
    let org_listen = free_loopback();
    let mut config = Config::new(catalog, free_loopback());
    config.secrets = SecretSource::with_root(dir);
    config.org = Some(OrgConfig { listen: org_listen });
    config.tenancy = Tenancy::MultiOrg(config.project_limits());
    config.discovery_enabled = false;
    config.lake.log = LakeLogKind::Pg;
    config.org_db = Some(OrgDbAdmin {
        host: pg_addr.ip().to_string(),
        port: pg_addr.port(),
        user: pg_user.to_owned(),
        password: SecretName::parse(pg_password_secret).expect("secret name"),
        ssl_mode: SslMode::Disabled,
        maintenance_database: "postgres".to_owned(),
        password_mode: PasswordMode::Verifier,
        deployment: Deployment::Cloud,
        credentials: None,
        install: Arc::new(NoInstallHook),
        lead: None,
    });
    (org_listen, config)
}

/// A controller with an org listener and an org Postgres at `pg_user@pg_addr`.
async fn controller_with_org_pg(
    pg_addr: std::net::SocketAddr,
    pg_user: &str,
    pg_password_secret: &str,
) -> (std::net::SocketAddr, CancellationToken, Boot) {
    let (org_listen, config) = org_pg_config(
        pg_addr,
        pg_user,
        pg_password_secret,
        CatalogStoreBackend::Mem,
    );
    let shutdown = CancellationToken::new();
    let boot = tokio::spawn(run_with(
        config,
        Arc::new(NoInstallHook),
        None,
        None,
        shutdown.clone(),
    ));
    (org_listen, shutdown, boot)
}

async fn org_client(
    addr: std::net::SocketAddr,
    boot: &Boot,
) -> StairOrgClient<tonic::transport::Channel> {
    // A waiting controller accepts on this port too and refuses every call (P13.11 D2).
    while !leads(addr).await {
        assert!(!boot.is_finished(), "controller stopped before serving");
        sleep(Duration::from_millis(20)).await;
    }
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).expect("uri");
    StairOrgClient::new(endpoint.connect().await.expect("the leader accepts"))
}

/// `message` with the Table API's token.
fn authed<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.metadata_mut().insert(
        "authorization",
        "Bearer table-api-token".parse().expect("ascii header"),
    );
    request
}

async fn apply(
    client: &mut StairOrgClient<tonic::transport::Channel>,
    org: &str,
    document: &str,
    deadline: Duration,
) -> Result<(), tonic::Status> {
    apply_with_id(client, org, document, deadline, "").await
}

async fn apply_with_id(
    client: &mut StairOrgClient<tonic::transport::Channel>,
    org: &str,
    document: &str,
    deadline: Duration,
    deploy_id: &str,
) -> Result<(), tonic::Status> {
    send(client, org, document, None, deadline, deploy_id).await
}

async fn apply_on(
    client: &mut StairOrgClient<tonic::transport::Channel>,
    org: &str,
    document: &str,
    base_revision: Option<String>,
    deadline: Duration,
) -> Result<(), tonic::Status> {
    send(client, org, document, base_revision, deadline, "").await
}

async fn send(
    client: &mut StairOrgClient<tonic::transport::Channel>,
    org: &str,
    document: &str,
    base_revision: Option<String>,
    deadline: Duration,
    deploy_id: &str,
) -> Result<(), tonic::Status> {
    let mut apply = authed(ApplyOrgDocumentRequest {
        org_id: org.to_owned(),
        document: document.to_owned(),
        by: "test-user".to_owned(),
        base_revision,
        deploy: false,
        source_destination: false,
        deploy_id: deploy_id.to_owned(),
    });
    apply.set_timeout(deadline);
    client.apply_org_document(apply).await.map(|_| ())
}

/// Applies on top of the stored document, as a caller that just pulled would.
async fn apply_again(
    client: &mut StairOrgClient<tonic::transport::Channel>,
    org: &str,
    document: &str,
    deadline: Duration,
) -> Result<(), tonic::Status> {
    let stored = client
        .get_org_document(authed(GetOrgDocumentRequest {
            org_id: org.to_owned(),
        }))
        .await?
        .into_inner();
    apply_on(client, org, document, Some(stored.revision), deadline).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn apply_log_failed_apply_logs_one_org_and_code_line() {
    let captured = Captured::default();
    tracing::subscriber::set_global_default(captured.clone())
        .expect("one subscriber per test process");
    // The provisioner resolves the password through the process environment (`from_env`).
    // SAFETY: set before any task reads it; the live test below runs in its own process.
    unsafe { std::env::set_var("org-pg-password", PG_PASSWORD) };
    let (addr, shutdown, boot) =
        controller_with_org_pg(free_loopback(), "owner", "org-pg-password").await;
    let mut client = org_client(addr, &boot).await;
    // `stair_demo` is the only org that passes admission.
    let status = apply(&mut client, "stair_demo", DEMO, Duration::from_secs(10))
        .await
        .expect_err("refused");
    shutdown.cancel();

    let lines = captured.0.lock().unwrap().clone();
    let outcome: Vec<_> = lines
        .iter()
        .filter(|l| l.contains("apply failed"))
        .collect();
    assert_eq!(outcome.len(), 1, "one outcome line, got {lines:?}");
    assert!(outcome[0].contains("org=\"stair_demo\""), "{outcome:?}");
    assert!(
        outcome[0].contains(&format!("code={:?}", status.code())),
        "{outcome:?} vs {status:?}"
    );
    assert!(
        lines.iter().any(|l| l.contains("org database step failed")),
        "a Transient failure keeps its detail line: {lines:?}"
    );
    for line in &lines {
        assert!(
            !line.contains("://") && !line.contains(PG_PASSWORD),
            "{line}"
        );
    }
}

async fn pump(
    mut from: tokio::net::tcp::OwnedReadHalf,
    mut to: tokio::net::tcp::OwnedWriteHalf,
    delay_ms: Arc<std::sync::atomic::AtomicU64>,
) {
    use std::sync::atomic::Ordering::Relaxed;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut buf = vec![0_u8; 16 * 1024];
    while let Ok(n @ 1..) = from.read(&mut buf).await {
        tokio::time::sleep(Duration::from_millis(delay_ms.load(Relaxed))).await;
        if to.write_all(&buf[..n]).await.is_err() {
            return;
        }
    }
}

/// Forwards `listen` to `target`, sleeping `delay_ms` before each chunk in either direction.
async fn delaying_proxy(
    target: std::net::SocketAddr,
    delay_ms: Arc<std::sync::atomic::AtomicU64>,
) -> std::net::SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("proxy listener");
    let listen = listener.local_addr().expect("proxy addr");
    tokio::spawn(async move {
        loop {
            let Ok((client, _)) = listener.accept().await else {
                return;
            };
            let Ok(server) = tokio::net::TcpStream::connect(target).await else {
                continue;
            };
            let (client_rd, client_wr) = client.into_split();
            let (server_rd, server_wr) = server.into_split();
            tokio::spawn(pump(client_rd, server_wr, Arc::clone(&delay_ms)));
            tokio::spawn(pump(server_rd, client_wr, Arc::clone(&delay_ms)));
        }
    });
    listen
}

const ONE_TABLE: &str = r#"{"tables":{"ops":{"kind":"operational","key":["id"],
    "columns":[{"name":"id","type":"bigint","nullable":false}]}}}"#;

/// BU-V6: a first apply that outruns its deadline answers a deadline status; the second apply
/// waits on the org lock, resumes and stores the revision.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn apply_deadline_resumes_after_latency() {
    use std::sync::atomic::Ordering::Relaxed;
    let captured = Captured::default();
    tracing::subscriber::set_global_default(captured.clone()).expect("one subscriber");
    let var = |name: &str| std::env::var(name).unwrap_or_else(|_| panic!("blocked: {name}"));
    let pg: std::net::SocketAddr =
        format!("{}:{}", var("STAIR_ORG_PG_HOST"), var("STAIR_ORG_PG_PORT"))
            .parse()
            .expect("STAIR_ORG_PG_HOST must be an IP address");
    let secret = var("STAIR_ORG_PG_PASSWORD_SECRET");
    let delay_ms = Arc::new(std::sync::atomic::AtomicU64::new(500));
    let proxy = delaying_proxy(pg, Arc::clone(&delay_ms)).await;
    let (addr, shutdown, boot) =
        controller_with_org_pg(proxy, &var("STAIR_ORG_PG_USER"), &secret).await;
    let mut client = org_client(addr, &boot).await;
    let org = format!("resume_{}", std::process::id());

    let first = apply(&mut client, &org, ONE_TABLE, Duration::from_secs(3))
        .await
        .expect_err("the first apply outruns its deadline");
    // tonic cancels the call client-side (`Cancelled`); the server may answer `DeadlineExceeded`.
    assert!(
        matches!(
            first.code(),
            tonic::Code::DeadlineExceeded | tonic::Code::Cancelled
        ),
        "{first:?}"
    );

    // The second apply queues on the org lock until the detached first apply ends.
    delay_ms.store(0, Relaxed);
    apply(&mut client, &org, ONE_TABLE, Duration::from_secs(60))
        .await
        .expect("the second apply resumes and stores the revision");

    // The failed first apply logged its line; the successful second logged none.
    let failed = captured
        .0
        .lock()
        .unwrap()
        .iter()
        .filter(|l| l.contains("apply failed"))
        .count();
    assert_eq!(failed, 1);

    // A plain apply (no base revision) is now refused: the revision is stored.
    let again = apply(&mut client, &org, ONE_TABLE, Duration::from_secs(60))
        .await
        .expect_err("the stored revision refuses a plain apply");
    assert_eq!(again.code(), tonic::Code::AlreadyExists, "{again:?}");
    shutdown.cancel();
}

/// Tells the test that steps 1 to 4 are done, and never lets step 5 end.
#[derive(Debug)]
struct Parks(tokio::sync::mpsc::UnboundedSender<()>);

#[async_trait::async_trait]
impl OrgInstallHook for Parks {
    async fn install(&self, _: &mut PgSession, _: &OrgInstallPlan<'_>) -> Result<(), InstallError> {
        let _ = self.0.send(());
        std::future::pending().await
    }

    fn purge_table(&self, _: TableId) -> Option<Statement> {
        None
    }

    fn function_rows(&self, _: &[String], _: &[(String, [u8; 16], bool)]) -> Vec<Statement> {
        Vec::new()
    }
}

/// P13.11 D15 on a real org Postgres: a controller dies with its first deploy at step 5, and the
/// next one on the same catalog finishes it. Without the deploy record the request sent again
/// would be refused, because the document is already stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn p1311_a_first_deploy_cut_at_a_real_step_is_finished() {
    let var = |name: &str| std::env::var(name).unwrap_or_else(|_| panic!("blocked: {name}"));
    let pg: std::net::SocketAddr =
        format!("{}:{}", var("STAIR_ORG_PG_HOST"), var("STAIR_ORG_PG_PORT"))
            .parse()
            .expect("STAIR_ORG_PG_HOST must be an IP address");
    let (user, secret) = (
        var("STAIR_ORG_PG_USER"),
        var("STAIR_ORG_PG_PASSWORD_SECRET"),
    );
    // A folder of its own: the usage store is a `usage.db` beside the catalog file.
    let folder = std::env::temp_dir().join(format!("stair-cut-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&folder);
    std::fs::create_dir_all(&folder).expect("catalog folder");
    let path = folder.join("catalog.db");
    let catalog = CatalogStoreBackend::Sql {
        url: CatalogUrl::parse(&format!("sqlite://{}", path.display())).expect("sqlite url"),
    };
    let org = format!("cut_{}", std::process::id());
    let deploy_id = "5f0b2a34-7c1e-4a2b-9d61-0f6a3c8e1b47";

    // Its own runtime: shutting that down ends every task of the leader, as a crash does.
    let dying = tokio::runtime::Runtime::new().expect("runtime");
    let (reached, mut at_step_5) = tokio::sync::mpsc::unbounded_channel();
    let (addr, config) = org_pg_config(pg, &user, &secret, catalog.clone());
    let boot = dying.spawn(run_with(
        config,
        Arc::new(Parks(reached)),
        None,
        None,
        CancellationToken::new(),
    ));
    let mut client = org_client(addr, &boot).await;
    let cut_org = org.clone();
    let cut = tokio::spawn(async move {
        let deadline = Duration::from_secs(120);
        apply_with_id(&mut client, &cut_org, ONE_TABLE, deadline, deploy_id).await
    });
    tokio::time::timeout(Duration::from_secs(60), at_step_5.recv())
        .await
        .expect("step 5 is reached")
        .expect("the hook is alive");
    dying.shutdown_background();
    let cut = cut.await.expect("join").expect_err("the leader died");
    assert!(!cut.metadata().contains_key("stair-deploy"), "{cut:?}");

    let (addr, config) = org_pg_config(pg, &user, &secret, catalog);
    let shutdown = CancellationToken::new();
    let boot = tokio::spawn(run_with(
        config,
        Arc::new(NoInstallHook),
        None,
        None,
        shutdown.clone(),
    ));
    let mut client = org_client(addr, &boot).await;
    // The new leader may still be booting, which settles nothing: ask again.
    let deadline = Duration::from_secs(60);
    let finished = tokio::time::timeout(deadline, async {
        loop {
            match apply_with_id(&mut client, &org, ONE_TABLE, deadline, deploy_id).await {
                Err(status) if status.code() == tonic::Code::Unavailable => {
                    if status.metadata().contains_key("stair-deploy") {
                        return Err(status);
                    }
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                answered => return answered,
            }
        }
    })
    .await
    .expect("the deploy is answered");
    shutdown.cancel();
    let _ = std::fs::remove_dir_all(&folder);
    finished.expect("the cut deploy is finished");
}

fn var(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("blocked: {name} is not set"))
}

/// The catalog that two controllers share.
fn catalog_url() -> String {
    var("STAIR_CATALOG_TEST_POSTGRES_URL")
}

fn shared_catalog() -> CatalogStoreBackend {
    CatalogStoreBackend::Sql {
        url: CatalogUrl::parse(&catalog_url()).expect("catalog url"),
    }
}

/// A second owner of the shared catalog, taken as soon as the lock is free.
async fn take_catalog(limit: Duration) -> SqlJobSpecStore {
    timeout(limit, async {
        loop {
            match SqlJobSpecStore::connect_with(shared_catalog(), StoreOptions::default()).await {
                Ok(store) => return store,
                Err(error) => {
                    assert!(SqlJobSpecStore::is_lock_held(&error), "{error}");
                    sleep(Duration::from_millis(100)).await;
                }
            }
        }
    })
    .await
    .expect("the lock is free in time")
}

/// Stores a result, so no later leader of this catalog runs the deploy.
async fn settle(store: &SqlJobSpecStore, id: DeployId) {
    let ended = DeployResult::Err {
        code: tonic::Code::FailedPrecondition as i32,
        message: "test over".to_owned(),
    };
    store.finish(id, &ended).await.expect("finish");
}

/// A leader on the shared catalog whose first deploy of one org is parked at step 5.
struct Parked {
    /// Its own runtime: shutting it down ends a leader that never stops by itself.
    runtime: tokio::runtime::Runtime,
    control: std::net::SocketAddr,
    shutdown: CancellationToken,
    boot: Boot,
    deploy: tokio::task::JoinHandle<Result<(), tonic::Status>>,
}

async fn park_a_deploy(stop_wait: Option<Duration>, org: &str, deploy_id: &str) -> Parked {
    let pg: std::net::SocketAddr =
        format!("{}:{}", var("STAIR_ORG_PG_HOST"), var("STAIR_ORG_PG_PORT"))
            .parse()
            .expect("STAIR_ORG_PG_HOST must be an IP address");
    let (user, secret) = (
        var("STAIR_ORG_PG_USER"),
        var("STAIR_ORG_PG_PASSWORD_SECRET"),
    );
    let (addr, mut config) = org_pg_config(pg, &user, &secret, shared_catalog());
    config.stop_wait = stop_wait;
    let control = config.listen;
    let shutdown = CancellationToken::new();
    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    let (reached, mut at_step_5) = tokio::sync::mpsc::unbounded_channel();
    let boot = runtime.spawn(run_with(
        config,
        Arc::new(Parks(reached)),
        None,
        None,
        shutdown.clone(),
    ));
    let mut client = org_client(addr, &boot).await;
    let (org, deploy_id) = (org.to_owned(), deploy_id.to_owned());
    let deploy = tokio::spawn(async move {
        let deadline = Duration::from_secs(120);
        apply_with_id(&mut client, &org, ONE_TABLE, deadline, &deploy_id).await
    });
    timeout(Duration::from_secs(60), at_step_5.recv())
        .await
        .expect("step 5 is reached")
        .expect("the hook is alive");
    Parked {
        runtime,
        control,
        shutdown,
        boot,
        deploy,
    }
}

async fn leads(addr: std::net::SocketAddr) -> bool {
    let Ok(endpoint) = Endpoint::from_shared(format!("http://{addr}")) else {
        return false;
    };
    let Ok(channel) = endpoint.timeout(Duration::from_secs(1)).connect().await else {
        return false;
    };
    let request = HealthCheckRequest {
        service: SERVICE_NAME.to_owned(),
    };
    HealthClient::new(channel)
        .check(request)
        .await
        .is_ok_and(|health| health.into_inner().status == ServingStatus::Serving as i32)
}

/// V25 (D12): a stopping leader with no stop wait keeps its running deploy and the lock. With
/// 5 s it aborts the deploy, stores no result and frees the lock within 6 s.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs STAIR_ORG_PG_* and STAIR_CATALOG_TEST_POSTGRES_URL"]
async fn p1311_only_a_stop_wait_ends_a_stopping_leaders_deploy() {
    let org = format!("stop_{}", std::process::id());
    let id = DeployId::new(uuid::Uuid::new_v4());

    let parked = park_a_deploy(Some(Duration::from_secs(5)), &org, &id.get().to_string()).await;
    let stopped = Instant::now();
    parked.shutdown.cancel();
    timeout(Duration::from_secs(6), parked.boot)
        .await
        .expect("run returns at the stop wait")
        .expect("join")
        .expect("a clean stop");
    let next = take_catalog(Duration::from_secs(6).saturating_sub(stopped.elapsed())).await;
    let record = next.find(id).await.expect("find").expect("recorded");
    assert!(
        matches!(record.state, DeployState::Unfinished { .. }),
        "{:?}",
        record.state
    );
    let cut = parked.deploy.await.expect("join").expect_err("aborted");
    assert!(!cut.metadata().contains_key("stair-deploy"), "{cut:?}");
    settle(&next, id).await;
    drop(next);
    parked.runtime.shutdown_background();

    let id = DeployId::new(uuid::Uuid::new_v4());
    let org = format!("wait_{}", std::process::id());
    let parked = park_a_deploy(None, &org, &id.get().to_string()).await;
    parked.shutdown.cancel();
    sleep(Duration::from_secs(8)).await;
    assert!(!parked.boot.is_finished(), "the deploy was cut");
    let held = SqlJobSpecStore::connect_with(shared_catalog(), StoreOptions::default()).await;
    assert!(held.is_err(), "the lock was freed under a running deploy");
    parked.runtime.shutdown_background();
    settle(&take_catalog(Duration::from_secs(30)).await, id).await;
}

/// V24 (D2): a second owner takes the lock and the fence while a leader runs a long deploy.
/// The leader aborts it, waits for the lock and leads again; the process does not end.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs STAIR_ORG_PG_* and STAIR_CATALOG_TEST_POSTGRES_URL"]
async fn p1311_a_leader_that_lost_the_lock_waits_and_leads_again() {
    let org = format!("lost_{}", std::process::id());
    let id = DeployId::new(uuid::Uuid::new_v4());
    let parked = park_a_deploy(Some(Duration::from_secs(5)), &org, &id.get().to_string()).await;

    let mut admin = PgConnection::connect(&catalog_url())
        .await
        .expect("admin connection");
    let ended: Vec<bool> = sqlx::query_scalar(
        "SELECT pg_terminate_backend(l.pid) FROM pg_locks l \
         JOIN pg_database d ON d.oid = l.database \
         WHERE d.datname = current_database() AND l.locktype = 'advisory' AND l.granted",
    )
    .fetch_all(&mut admin)
    .await
    .expect("end the lock session");
    assert_eq!(ended, [true]);
    let second = take_catalog(Duration::from_secs(10)).await;
    let taken = second.fence_epoch();
    drop(second);

    let cut = timeout(Duration::from_secs(15), parked.deploy)
        .await
        .expect("the deploy is aborted")
        .expect("join")
        .expect_err("aborted");
    assert!(!cut.metadata().contains_key("stair-deploy"), "{cut:?}");
    timeout(Duration::from_secs(30), async {
        loop {
            let epoch: i64 = sqlx::query_scalar("SELECT epoch FROM owner_fence WHERE id = 1")
                .fetch_one(&mut admin)
                .await
                .expect("owner_fence");
            if epoch > taken && leads(parked.control).await {
                return;
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("it leads again");
    assert!(!parked.boot.is_finished(), "run ended");

    parked.shutdown.cancel();
    timeout(Duration::from_secs(15), parked.boot)
        .await
        .expect("run returns")
        .expect("join")
        .expect("a clean stop");
    settle(&take_catalog(Duration::from_secs(30)).await, id).await;
    parked.runtime.shutdown_background();
}

const TWO_COLUMNS: &str = r#"{"tables":{"ops":{"kind":"operational","key":["id"],
    "columns":[{"name":"id","type":"bigint","nullable":false},{"name":"note","type":"varchar"}]}}}"#;

const LONG: Duration = Duration::from_secs(60);

/// A controller on the operator Postgres, and a client of it.
async fn live_controller() -> (StairOrgClient<tonic::transport::Channel>, CancellationToken) {
    let var = |name: &str| std::env::var(name).unwrap_or_else(|_| panic!("blocked: {name}"));
    let pg: std::net::SocketAddr =
        format!("{}:{}", var("STAIR_ORG_PG_HOST"), var("STAIR_ORG_PG_PORT"))
            .parse()
            .expect("STAIR_ORG_PG_HOST must be an IP address");
    let secret = var("STAIR_ORG_PG_PASSWORD_SECRET");
    let (addr, shutdown, boot) =
        controller_with_org_pg(pg, &var("STAIR_ORG_PG_USER"), &secret).await;
    (org_client(addr, &boot).await, shutdown)
}

async fn superuser(database: Option<&str>) -> PgSession {
    let url = std::env::var("STAIR_ORG_PG_SETUP_URL")
        .unwrap_or_else(|_| panic!("blocked: STAIR_ORG_PG_SETUP_URL"));
    let mut config = PgConfig::from_url(&url).expect("setup url");
    if let Some(database) = database {
        config.database = database.to_owned();
    }
    config.connect().await.expect("setup session")
}

/// Locks the one table of an org database in `mode`, in the session's open transaction.
async fn lock_table(session: &mut PgSession, mode: &str) {
    session
        .execute(&format!(
            "DO $$ DECLARE held regclass; BEGIN \
             SELECT oid INTO STRICT held FROM pg_class \
             WHERE relnamespace = 'public'::regnamespace AND relkind = 'r'; \
             EXECUTE format('LOCK TABLE %s IN {mode} MODE', held); END $$"
        ))
        .await
        .expect("lock");
}

/// One org of this test run with `ONE_TABLE` applied, and its database.
struct Applied {
    org: String,
    database: String,
}

impl Applied {
    async fn create(client: &mut StairOrgClient<tonic::transport::Channel>, name: &str) -> Self {
        let org = format!("wait_{name}_{}", std::process::id());
        apply(client, &org, ONE_TABLE, LONG)
            .await
            .expect("first apply");
        let mut su = superuser(None).await;
        let found = su
            .query_rows_text(&format!(
                "SELECT datname FROM pg_database \
                 WHERE shobj_description(oid, 'pg_database') = 'stair-org:{org}'"
            ))
            .await
            .expect("org database");
        su.close().await;
        let database = found[0][0].clone().expect("name");
        Self { org, database }
    }

    /// A session that holds the table as a merge does, until it commits.
    async fn merge(&self) -> PgSession {
        self.hold("EXCLUSIVE").await
    }

    /// A session with an open transaction that holds the table in `mode`.
    async fn hold(&self, mode: &str) -> PgSession {
        let mut session = superuser(Some(&self.database)).await;
        session.begin().await.expect("begin");
        lock_table(&mut session, mode).await;
        session
    }

    async fn drop_database(self) {
        let mut su = superuser(None).await;
        su.execute(&format!("DROP DATABASE {} WITH (FORCE)", self.database))
            .await
            .expect("drop database");
        su.close().await;
    }
}

/// V25 through a controller. One test, because a controller binds the fixed metrics port and
/// nextest runs tests in parallel processes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn lock_wait_an_apply_through_a_controller() {
    let (mut client, shutdown) = live_controller().await;
    an_equal_document_ends_while_the_document_row_is_held(&mut client).await;
    other_orgs_apply_while_an_apply_waits(&mut client).await;
    an_apply_that_loses_a_deadlock_asks_again(&mut client).await;
    a_table_never_let_go_ends_the_apply_with_its_name(&mut client).await;
    shutdown.cancel();
}

/// A task holds the document row while it writes. An apply with an equal document does not
/// ask for it.
async fn an_equal_document_ends_while_the_document_row_is_held(
    client: &mut StairOrgClient<tonic::transport::Channel>,
) {
    let applied = Applied::create(client, "equal").await;
    let mut task = superuser(Some(&applied.database)).await;
    task.begin().await.expect("begin");
    let held = task
        .query_rows_text(
            "SELECT declaration FROM stair_meta.schedule_slot \
             WHERE kind = 'document' AND name = '' FOR SHARE",
        )
        .await
        .expect("hold");
    assert_eq!(held.len(), 1, "the apply stored its fingerprint");

    let started = std::time::Instant::now();
    apply_again(client, &applied.org, ONE_TABLE, LONG)
        .await
        .expect("an equal document");

    // Less than one wait for a lock.
    assert!(started.elapsed() < Duration::from_millis(1500), "waited");
    task.commit().await.expect("release");
    task.close().await;
    applied.drop_database().await;
}

/// Two applies meet a held table. A third org's apply ends meanwhile, so the two hold no
/// place while they wait, and both end after the holders let go.
async fn other_orgs_apply_while_an_apply_waits(
    client: &mut StairOrgClient<tonic::transport::Channel>,
) {
    let first = Applied::create(client, "first").await;
    let second = Applied::create(client, "second").await;
    let third = Applied::create(client, "third").await;
    let mut merges = [first.merge().await, second.merge().await];

    let waiting = [&first, &second].map(|held| {
        let (mut client, org) = (client.clone(), held.org.clone());
        tokio::spawn(async move { apply_again(&mut client, &org, TWO_COLUMNS, LONG).await })
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    apply_again(client, &third.org, TWO_COLUMNS, Duration::from_secs(5))
        .await
        .expect("another org does not wait for the held tables");
    assert!(waiting.iter().all(|apply| !apply.is_finished()));

    for merge in &mut merges {
        merge.commit().await.expect("release");
    }
    for apply in waiting {
        apply
            .await
            .expect("apply task")
            .expect("ends after the release");
    }

    for merge in merges {
        merge.close().await;
    }
    for applied in [first, second, third] {
        applied.drop_database().await;
    }
}

/// A session has written the table, so the apply waits for `EXCLUSIVE`. The session then asks
/// for a lock the apply holds, and Postgres fails the apply with `40P01`; it asks again. That
/// lock is on the bindings, which step 5 has read: on the table itself the second to ask fails
/// at once, and that is the session here. The wait for `ACCESS EXCLUSIVE` cannot show this: it
/// is not above the default `deadlock_timeout`, so it ends before a deadlock is looked for.
async fn an_apply_that_loses_a_deadlock_asks_again(
    client: &mut StairOrgClient<tonic::transport::Channel>,
) {
    let applied = Applied::create(client, "deadlock").await;
    let mut merge = applied.hold("ROW EXCLUSIVE").await;
    let apply = {
        let (mut client, org) = (client.clone(), applied.org.clone());
        tokio::spawn(async move { apply_again(&mut client, &org, TWO_COLUMNS, LONG).await })
    };
    let mut su = superuser(Some(&applied.database)).await;
    // Asked within `deadlock_timeout` of the apply's wait, so the apply is the first to look
    // for the cycle, and the one that fails.
    let asked = std::time::Instant::now();
    while su
        .query_i64(
            "SELECT count(*) FROM pg_locks l JOIN pg_database d ON d.oid = l.database \
             WHERE d.datname = current_database() AND NOT l.granted \
             AND l.mode = 'ExclusiveLock'",
        )
        .await
        .expect("locks")
        == 0
    {
        assert!(asked.elapsed() < LONG, "the apply asked for no lock");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    merge
        .execute("LOCK TABLE stair_meta.table_binding IN ACCESS EXCLUSIVE MODE")
        .await
        .expect("the apply is the one that fails");
    merge.commit().await.expect("release");
    apply.await.expect("apply task").expect("asked again");

    // A plain `Ok` is not enough: an apply that leaves the table unreached answers it too.
    let columns = su
        .query_i64("SELECT count(*) FROM information_schema.columns WHERE table_schema = 'public'")
        .await
        .expect("columns");
    assert_eq!(columns, 2);
    // It was a deadlock, not a wait that ran out. The count arrives after the backend's work.
    let asked = std::time::Instant::now();
    while su
        .query_i64("SELECT deadlocks FROM pg_stat_database WHERE datname = current_database()")
        .await
        .expect("statistics")
        == 0
    {
        assert!(asked.elapsed() < Duration::from_secs(10), "no deadlock");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    su.close().await;
    merge.close().await;
    applied.drop_database().await;
}

async fn a_table_never_let_go_ends_the_apply_with_its_name(
    client: &mut StairOrgClient<tonic::transport::Channel>,
) {
    let held = Applied::create(client, "never").await;
    let mut merge = held.merge().await;
    let deadline = Duration::from_secs(12);

    let started = std::time::Instant::now();
    let err = apply_again(client, &held.org, TWO_COLUMNS, deadline)
        .await
        .expect_err("the table stays held");

    let waited = started.elapsed();
    assert_eq!(err.code(), tonic::Code::DeadlineExceeded, "{err:?}");
    assert!(
        err.message().starts_with(
            "`ops` is busy with reads or writes that do not end; send the same document again"
        ),
        "{err:?}"
    );
    // It asked again until no further round fitted.
    assert!(
        waited > Duration::from_secs(6) && waited < deadline,
        "{waited:?}"
    );

    merge.commit().await.expect("release");
    merge.close().await;
    apply_again(client, &held.org, TWO_COLUMNS, LONG)
        .await
        .expect("the same document, sent again");
    held.drop_database().await;
}
