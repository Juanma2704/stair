// SPDX-License-Identifier: Apache-2.0
//! `PHASE1_P1.3_CONTROLLER.md` §13: the controller runs in-process against a
//! real catalog, membership and admission are reachable over a real socket, and
//! activated workers are dialed, assigned, reconnected, and listened to over real
//! `StairWorker` streams.
//!
//! Fake workers are `stair_control::testing::FakeHandler` behind the real
//! `WorkerControlService`, served on loopback — so every assertion goes through
//! the controller's own dial, handshake, push, and response path rather than a
//! stub. That is also why there is no test-only "inject a worker report" command
//! (§8): a fake worker emitting a real `TaskProgress` is the stronger test.
//!
//! The admission *matrix* lives beside the gate in `src/admission.rs`; what is
//! here is what only an end-to-end process can show — a `ProvisionPhase` flip
//! driven by the wire, and a restart that reloads durable state.

use std::net::SocketAddr;
use std::num::NonZeroU32;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use stair_bridge::{CONTROL_TOKEN_TABLE_API, CONTROL_TOKEN_WORKER, SecretSource};
use stair_catalog::{
    CatalogStoreBackend, CatalogUrl, JobSpecMutation, JobSpecStore, KafkaConnect, Namespace, OrgId,
    Parallelism, PartitionId, PipelineId, ProvisionPhase, SinkRef, SpecId, SqlJobSpecStore,
    TaskSpec, TopicName,
};
use stair_control::pb;
use stair_control::pb::control::stair_control_client::StairControlClient;
use stair_control::pb::worker::stair_worker_server::StairWorkerServer;
use stair_control::pb::worker::worker_control_response::Response as WireResponse;
use stair_control::testing::FakeHandler;
use stair_control::{RESPONSE_CHANNEL_CAPACITY, TaskId, WorkerControlService};
use stair_controller::{
    ApplySpec, BootError, Config, CreateType, SpecEntry, run, run_with_discovery, run_with_jobs,
};
use stair_log::{LogProvision, MemLog};
use stair_rt::CancellationToken;
use stair_worker::fake::{FakeFactory, FakeScript, SlotLog};
use stair_worker::{Config as WorkerConfig, HostConfig, StopReason, run_with_factory};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Code, Request, Status};
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;

const ORG: &str = "acme";
/// The bootstrap token `control_secrets` gives the worker kind.
const WORKER_TOKEN: &str = "worker-token";
/// Comfortably longer than any assertion needs, so a Foreground wait only ends
/// because the controller ended it.
const GENEROUS: Duration = Duration::from_secs(10);
/// Long enough to prove a call is still blocked on a loaded box.
const SETTLE: Duration = Duration::from_millis(200);

/// Long enough that a loaded CI box does not flake, short enough that a real
/// hang still fails the run.
const PATIENCE: Duration = Duration::from_secs(30);
const POLL_INTERVAL: Duration = Duration::from_millis(20);
/// Fast enough to soak several passes per test, slow enough to stay a tick.
const TEST_TICK: Duration = Duration::from_millis(25);

/// Poll `probe` until it holds, or fail the test.
async fn eventually(label: &str, probe: impl AsyncFn() -> bool) {
    let deadline = Instant::now() + PATIENCE;
    while Instant::now() < deadline {
        if probe().await {
            return;
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
    panic!("timed out waiting for {label}");
}

/// A `stair-worker` stand-in: the real `StairWorker` service over a scripted
/// [`FakeHandler`], on a real loopback port so the controller dials it exactly
/// as it would a pod.
struct FakeWorker {
    addr: SocketAddr,
    handler: FakeHandler,
    server: JoinHandle<()>,
    /// What the last `register_worker` returned (P13.11 D6).
    secret: std::sync::Mutex<String>,
}

impl FakeWorker {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a loopback port is available");
        let addr = listener
            .local_addr()
            .expect("a bound listener has an address");
        let handler = FakeHandler::new();

        let service = StairWorkerServer::new(WorkerControlService::new(handler.clone()));
        let server = tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(service)
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });

        Self {
            addr,
            handler,
            server,
            secret: std::sync::Mutex::default(),
        }
    }

    /// One entry per session: the worker resets before every `InitAck`, so this
    /// counts handshakes, not messages (P1.1 rule 2).
    fn sessions(&self) -> Vec<pb::worker::Init> {
        self.handler.reset_calls()
    }

    fn assignments(&self) -> Vec<pb::worker::AssignTasks> {
        self.handler.apply_calls()
    }

    /// Emit a worker-initiated response outside the call that produced the
    /// sender — what a task completing (or a pod draining) looks like.
    fn emit(&self, response: WireResponse) {
        self.handler
            .send(pb::worker::WorkerControlResponse {
                response: Some(response),
            })
            .expect("the control stream is open");
    }
}

impl Drop for FakeWorker {
    fn drop(&mut self) {
        self.server.abort();
    }
}

/// Product `stair-worker` with a scriptable factory. Membership and the
/// apply loop are real; only task bodies are faked.
struct LiveWorker {
    factory: FakeFactory,
    shutdown: CancellationToken,
    run: Option<JoinHandle<Result<(), stair_worker::BootError>>>,
}

impl LiveWorker {
    async fn start(controller: SocketAddr) -> Self {
        Self::start_with_slots(controller, 4).await
    }

    async fn start_with_slots(controller: SocketAddr, slots: u32) -> Self {
        // The worker reads its bootstrap token as the secret `control-token-worker` (P12.44 D9). Every
        // case uses the same token, so one process-wide value serves them all.
        static TOKEN: std::sync::Once = std::sync::Once::new();
        TOKEN.call_once(|| {
            // SAFETY: runs once, before any LiveWorker task reads the environment.
            unsafe { std::env::set_var(CONTROL_TOKEN_WORKER, WORKER_TOKEN) };
        });
        let factory = FakeFactory::new();
        factory.set_default(FakeScript::streaming());

        let mut config = WorkerConfig::new(format!("http://{controller}"));
        config.listen = free_loopback();
        config.host = HostConfig::test();
        config.slots = slots;

        let shutdown = CancellationToken::new();
        let run = tokio::spawn(run_with_factory(
            config,
            shutdown.clone(),
            factory.clone(),
            None,
        ));

        Self {
            factory,
            shutdown,
            run: Some(run),
        }
    }

    fn log(&self) -> Vec<SlotLog> {
        self.factory.log()
    }

    async fn stop(mut self) {
        self.shutdown.cancel();
        let run = self.run.take().expect("the worker task is still owned");
        timeout(PATIENCE, run)
            .await
            .expect("the worker process joins rather than hanging")
            .expect("the worker task does not panic")
            .expect("worker shutdown is clean");
    }
}

impl Drop for LiveWorker {
    fn drop(&mut self) {
        self.shutdown.cancel();
        if let Some(run) = self.run.take() {
            run.abort();
        }
    }
}

/// A running controller plus a client for it. One arrange for every case.
struct Cluster {
    listen: SocketAddr,
    channel: Channel,
    shutdown: CancellationToken,
    controller: JoinHandle<Result<(), BootError>>,
    store: Arc<dyn JobSpecStore>,
}

impl Cluster {
    async fn start() -> Self {
        let sql = Arc::new(
            SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
                .await
                .expect("an in-memory catalog always connects"),
        );
        Self::start_with(Arc::clone(&sql) as Arc<dyn JobSpecStore>).await
    }

    async fn start_on(catalog: CatalogStoreBackend) -> Self {
        let sql = Arc::new(
            SqlJobSpecStore::connect(catalog)
                .await
                .expect("catalog connects"),
        );
        Self::start_with(Arc::clone(&sql) as Arc<dyn JobSpecStore>).await
    }

    async fn start_with(store: Arc<dyn JobSpecStore>) -> Self {
        Self::start_at(free_loopback(), store).await
    }

    async fn start_at(listen: SocketAddr, store: Arc<dyn JobSpecStore>) -> Self {
        let mut config = Config::new(CatalogStoreBackend::Mem, listen);
        config.secrets = control_secrets();
        config.reconcile_tick = TEST_TICK;
        config.discovery_enabled = false;
        config.kafka = Some(KafkaConnect::new("broker:9092", None, None, None, None));

        let shutdown = CancellationToken::new();
        let controller = tokio::spawn(run_with_jobs(config, shutdown.clone(), Arc::clone(&store)));

        Self {
            listen,
            channel: connect(listen).await,
            shutdown,
            controller,
            store,
        }
    }

    /// Boot with a scripted broker so discovery can bind Sink specs.
    async fn start_with_discovery(provision: Arc<dyn LogProvision>) -> Self {
        let sql = Arc::new(
            SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
                .await
                .expect("an in-memory catalog always connects"),
        );
        let store = Arc::clone(&sql) as Arc<dyn JobSpecStore>;
        let listen = free_loopback();

        let mut config = Config::new(CatalogStoreBackend::Mem, listen);
        config.secrets = control_secrets();
        config.reconcile_tick = TEST_TICK;
        config.discovery_tick = TEST_TICK;
        config.kafka = Some(KafkaConnect::new("broker:9092", None, None, None, None));

        let shutdown = CancellationToken::new();
        let controller = tokio::spawn(run_with_discovery(
            config,
            shutdown.clone(),
            Arc::clone(&store),
            provision,
        ));

        Self {
            listen,
            channel: connect(listen).await,
            shutdown,
            controller,
            store,
        }
    }

    fn control(&self) -> Authenticated {
        StairControlClient::with_interceptor(self.channel.clone(), bearer as fn(_) -> _)
    }

    async fn health(&self) -> i32 {
        HealthClient::new(self.channel.clone())
            .check(tonic_health::pb::HealthCheckRequest {
                service: String::new(),
            })
            .await
            .expect("the health service answers")
            .into_inner()
            .status
    }

    async fn register(&self, worker: &FakeWorker) -> u32 {
        self.register_with_slots(worker, 4).await
    }

    async fn register_with_slots(&self, worker: &FakeWorker, slots: u32) -> u32 {
        let registered = self
            .control()
            .register_worker(pb::control::RegisterWorkerRequest {
                host: Some(pb::common::HostAddress {
                    host: worker.addr.ip().to_string(),
                    port: u32::from(worker.addr.port()),
                }),
                slots,
                resource_group: "default".to_owned(),
                version: "0.1.0".to_owned(),
                query_port: 0,
            })
            .await
            .expect("membership is served")
            .into_inner();
        *worker.secret.lock().expect("secret") = registered.worker_secret;
        registered.worker_id
    }

    async fn activate(&self, worker_id: u32) {
        self.control()
            .activate_worker(pb::control::ActivateWorkerRequest { worker_id })
            .await
            .expect("a registered worker can activate");
    }

    async fn heartbeat(&self, worker: &FakeWorker, worker_id: u32) -> Result<(), Status> {
        let mut request = Request::new(pb::control::HeartbeatRequest { worker_id });
        let secret = worker.secret.lock().expect("secret").clone();
        let metadata = request.metadata_mut();
        let id = worker_id.to_string().parse().expect("ascii");
        metadata.insert("x-stair-worker-id", id);
        metadata.insert("x-stair-worker-secret", secret.parse().expect("ascii"));
        self.control().heartbeat(request).await.map(|_| ())
    }

    /// Register, activate, and wait for a **new** session (not a leftover from
    /// a previous controller on the same fake worker).
    async fn admit(&self, worker: &FakeWorker) -> u32 {
        self.admit_with_slots(worker, 4).await
    }

    async fn admit_with_slots(&self, worker: &FakeWorker, slots: u32) -> u32 {
        let before = worker.sessions().len();
        let worker_id = self.register_with_slots(worker, slots).await;
        self.activate(worker_id).await;
        eventually("the controller to dial the worker", async || {
            worker.sessions().len() > before
        })
        .await;
        worker_id
    }

    /// Place a Sink pipeline (Provision no longer emits a SpecShape).
    async fn place_provision(&self, worker: &FakeWorker, pipeline_id: u64) -> u64 {
        self.place_sink(worker, pipeline_id, &[0]).await
    }

    async fn apply_and_bind_sink(&self, pipeline_id: u64, partitions: &[u32]) -> u64 {
        let revision = self
            .apply_spec(
                pipeline_id,
                &sink_spec_n(pipeline_id, partitions.len() as u32),
            )
            .await
            .expect("the create is admitted");
        let spec_id = u32::try_from(pipeline_id).expect("test ids fit") * 100;
        self.store
            .apply(
                Namespace::Org(OrgId::new(ORG)),
                None,
                JobSpecMutation::SetPartitionBinding {
                    spec_id: SpecId::new(spec_id),
                    partitions: partitions.iter().copied().map(PartitionId::new).collect(),
                },
            )
            .await
            .expect("a binding for a live spec commits");
        revision
    }

    /// Place a Sink pipeline after writing its partition binding.
    async fn place_sink(&self, worker: &FakeWorker, pipeline_id: u64, partitions: &[u32]) -> u64 {
        let revision = self.apply_and_bind_sink(pipeline_id, partitions).await;
        eventually("a placed sink assignment", async || {
            worker.assignments().iter().any(|assign| {
                assign.scope_id == u32::try_from(pipeline_id).expect("test ids fit")
                    && !is_stop_assignment(assign)
            })
        })
        .await;
        revision
    }

    /// `ApplyPipeline` under a real request deadline — which is what a
    /// Foreground create waits against (§10.1).
    async fn apply(
        &self,
        pipeline_id: u64,
        create_type: CreateType,
        if_not_exists: bool,
    ) -> Result<u64, Status> {
        self.apply_spec(
            pipeline_id,
            &sink_spec(pipeline_id, create_type, if_not_exists),
        )
        .await
    }

    async fn apply_spec(&self, pipeline_id: u64, spec: &ApplySpec) -> Result<u64, Status> {
        self.apply_spec_at(pipeline_id, spec, None).await
    }

    async fn apply_spec_at(
        &self,
        pipeline_id: u64,
        spec: &ApplySpec,
        expected: Option<u64>,
    ) -> Result<u64, Status> {
        self.control()
            .apply_pipeline(apply_request_with_expected(pipeline_id, spec, expected))
            .await
            .map(|response| response.into_inner().revision)
    }

    /// A Foreground create in flight on its own task, so a case can assert that
    /// it is *still* blocked before the worker reports.
    fn spawn_foreground(&self, pipeline_id: u64) -> JoinHandle<Result<u64, Status>> {
        let channel = self.channel.clone();
        tokio::spawn(async move {
            StairControlClient::with_interceptor(channel, bearer as fn(_) -> _)
                .apply_pipeline(apply_request(pipeline_id, CreateType::Foreground, true))
                .await
                .map(|response| response.into_inner().revision)
        })
    }

    async fn drop_pipeline(&self, pipeline_id: u64) -> Result<(), Status> {
        self.control()
            .drop_pipeline(pb::control::DropPipelineRequest {
                org_id: ORG.to_owned(),
                pipeline_id,
                expected_revision: None,
            })
            .await
            .map(|_| ())
    }

    /// The rows are still there: a plain create finds them.
    async fn assert_rows_survive(&self, pipeline_id: u64) {
        let status = self
            .apply(pipeline_id, CreateType::Background, false)
            .await
            .expect_err("the pipeline's rows are still registered");
        assert_eq!(status.code(), Code::AlreadyExists);
    }

    async fn stop(self) {
        self.shutdown.cancel();
        timeout(PATIENCE, self.controller)
            .await
            .expect("every owned task joins rather than hanging")
            .expect("the controller task does not panic")
            .expect("shutdown is clean");
    }
}

/// The control-plane secrets a controller boots from (P12.44 D8, D9): the credential key and the
/// two bootstrap tokens, in a directory of their own.
fn control_secrets() -> SecretSource {
    static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let dir =
        std::env::temp_dir().join(format!("stair-control-secrets-{}-{n}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("secrets dir");
    for (name, value) in [
        (
            "credential-key",
            "WUVMTE9XIFNVQk1BUklORVlFTExPVyBTVUJNQVJJTkU=",
        ),
        (CONTROL_TOKEN_WORKER, WORKER_TOKEN),
        (CONTROL_TOKEN_TABLE_API, "table-api-token"),
    ] {
        std::fs::write(dir.join(name), value).expect("secret file");
    }
    SecretSource::with_root(dir)
}

type Authenticated =
    StairControlClient<InterceptedService<Channel, fn(Request<()>) -> Result<Request<()>, Status>>>;

fn bearer(mut request: Request<()>) -> Result<Request<()>, Status> {
    let header = format!("Bearer {WORKER_TOKEN}")
        .parse()
        .expect("ascii header");
    request.metadata_mut().insert("authorization", header);
    Ok(request)
}

/// Probe a free loopback port and release it. The next bind in this process
/// usually gets the same port; tests accept the rare collision.
fn free_loopback() -> SocketAddr {
    std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|probe| probe.local_addr())
        .expect("a loopback port is available")
}

/// Singleton Provision `TaskId` for a test pipeline (`spec_id = pipeline * 100`).
fn provision_task_id(pipeline_id: u64) -> TaskId {
    let spec_id = u32::try_from(pipeline_id).expect("test ids fit") * 100;
    TaskId::new(spec_id, 0)
}

/// One well-formed apply, deadline included. Every case goes through here, so
/// there is no second copy of the request shape to drift.
fn apply_request(
    pipeline_id: u64,
    create_type: CreateType,
    if_not_exists: bool,
) -> Request<pb::control::ApplyPipelineRequest> {
    apply_request_with(
        pipeline_id,
        &sink_spec(pipeline_id, create_type, if_not_exists),
    )
}

fn apply_request_with(
    pipeline_id: u64,
    spec: &ApplySpec,
) -> Request<pb::control::ApplyPipelineRequest> {
    apply_request_with_expected(pipeline_id, spec, None)
}

fn apply_request_with_expected(
    pipeline_id: u64,
    spec: &ApplySpec,
    expected: Option<u64>,
) -> Request<pb::control::ApplyPipelineRequest> {
    let mut request = Request::new(pb::control::ApplyPipelineRequest {
        org_id: ORG.to_owned(),
        pipeline_id,
        spec: spec.encode(),
        expected_revision: expected,
    });
    request.set_timeout(GENEROUS);
    request
}

/// One well-formed `ApplySpec` per pipeline. `spec_id` is keyed off the
/// pipeline because it is unique store-wide, not per pipeline.
fn sink_spec(pipeline_id: u64, create_type: CreateType, if_not_exists: bool) -> ApplySpec {
    sink_spec_n_at(pipeline_id, 1, create_type, if_not_exists)
}

fn sink_spec_n(pipeline_id: u64, n: u32) -> ApplySpec {
    sink_spec_n_at(pipeline_id, n, CreateType::Background, false)
}

fn sink_spec_n_at(
    pipeline_id: u64,
    n: u32,
    create_type: CreateType,
    if_not_exists: bool,
) -> ApplySpec {
    ApplySpec {
        create_type,
        if_not_exists,
        parallelism: if n <= 1 {
            Parallelism::Singleton
        } else {
            Parallelism::Partitioned(NonZeroU32::new(n).expect("nonzero"))
        },
        specs: vec![SpecEntry {
            spec_id: u32::try_from(pipeline_id).expect("test ids fit") * 100,
            body: TaskSpec::Sink {
                stream: TopicName::new(format!("stream.output.acme.{pipeline_id}")),
                destination: SinkRef::new("warehouse"),
            },
            parallelism: None,
            input: None,
        }],
    }
}

/// What a worker says when a pipeline's tasks finish. `scope_id` *is* the
/// pipeline id on the wire (`From<PipelineId> for ScopeId`).
fn completed(pipeline_id: u64) -> WireResponse {
    WireResponse::Progress(pb::worker::TaskProgress {
        task_id: 1,
        scope_id: u32::try_from(pipeline_id).expect("test ids fit"),
        progress: Some(pb::worker::task_progress::Progress::Completed(
            pb::worker::Completed {},
        )),
    })
}

fn scope_failed(pipeline_id: u64) -> WireResponse {
    scope_failed_hint(pipeline_id, pb::worker::RetryHint::Unspecified)
}

fn scope_failed_hint(pipeline_id: u64, hint: pb::worker::RetryHint) -> WireResponse {
    WireResponse::ScopeFailure(pb::worker::ScopeFailure {
        scope_id: u32::try_from(pipeline_id).expect("test ids fit"),
        task_id: Some(1),
        error: "pgwire DDL rejected".to_owned(),
        score: 1,
        object_name: String::new(),
        sqlstate: String::new(),
        redacted_message: String::new(),
        retry_hint: i32::from(hint),
    })
}

fn deferred(pipeline_id: u64) -> WireResponse {
    WireResponse::Progress(pb::worker::TaskProgress {
        task_id: 1,
        scope_id: u32::try_from(pipeline_id).expect("test ids fit"),
        progress: Some(pb::worker::task_progress::Progress::Deferred(
            pb::worker::Deferred {
                missing: vec!["_orders_stream".to_owned()],
            },
        )),
    })
}

/// A file-backed SQLite catalog that outlives one controller, so a restart can
/// reload it (`Mem` would be a fresh database each time — P1.2 §13).
struct TempCatalog {
    path: PathBuf,
}

impl TempCatalog {
    fn new(label: &str) -> Self {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("the clock is after 1970")
            .as_nanos();
        Self {
            path: std::env::temp_dir().join(format!("stair-{label}-{unique}.sqlite")),
        }
    }

    fn backend(&self) -> CatalogStoreBackend {
        CatalogStoreBackend::Sql {
            url: CatalogUrl::parse(&format!("sqlite://{}", self.path.display()))
                .expect("temp sqlite url"),
        }
    }
}

impl Drop for TempCatalog {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

async fn connect(addr: SocketAddr) -> Channel {
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).expect("a valid http uri");

    for _ in 0..100 {
        if let Ok(channel) = endpoint.connect().await {
            return channel;
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
    panic!("the controller never accepted a connection on {addr}");
}

#[tokio::test]
async fn boots_on_an_in_memory_catalog_and_serves_membership() {
    let cluster = Cluster::start().await;
    let worker = FakeWorker::start().await;

    let health = cluster.health().await;
    let worker_id = cluster.register(&worker).await;

    assert_eq!(health, i32::from(ServingStatus::Serving));
    assert_eq!(worker_id, 1);
    assert!(
        worker.sessions().is_empty(),
        "a Starting worker is not dialed",
    );

    cluster.stop().await;
}

#[tokio::test]
async fn a_taken_port_fails_boot() {
    let held = std::net::TcpListener::bind("127.0.0.1:0").expect("a loopback port is available");
    let addr = held.local_addr().expect("a bound listener has an address");

    let mut config = Config::new(CatalogStoreBackend::Mem, addr);
    config.secrets = control_secrets();
    let boot = run(config, CancellationToken::new()).await;

    assert!(
        boot.is_err(),
        "a controller that cannot listen must not run"
    );
}

#[tokio::test]
async fn activate_dials_and_places_nothing_when_the_catalog_is_empty() {
    let cluster = Cluster::start().await;
    let worker = FakeWorker::start().await;

    let worker_id = cluster.admit(&worker).await;

    let init = worker.sessions().remove(0);
    assert_eq!(init.worker_id, worker_id);
    assert!(!init.term_id.is_empty(), "every Init is fenced by a term");
    assert_eq!(init.config_epoch, 1);
    assert!(
        worker.assignments().is_empty(),
        "an empty catalog has nothing to assign"
    );

    cluster.stop().await;
}

#[tokio::test]
async fn tick_sends_nothing_when_the_catalog_is_empty() {
    let cluster = Cluster::start().await;
    let worker = FakeWorker::start().await;

    cluster.admit(&worker).await;

    // Soak: many unconditional ticks, plus every bell and event they race.
    tokio::time::sleep(TEST_TICK * 20).await;

    assert!(
        worker.assignments().is_empty(),
        "render of an empty catalog must not invent assignments"
    );

    cluster.stop().await;
}

#[tokio::test]
async fn stream_drop_reconnects_and_repushes_without_touching_membership() {
    let cluster = Cluster::start().await;
    let worker = FakeWorker::start().await;

    // The first AssignTasks overruns the worker's bounded response channel,
    // which ends that session (P1.1 rule 8) without touching the worker
    // process — exactly a dropped stream from the controller's side.
    worker
        .handler
        .flood_next_apply(RESPONSE_CHANNEL_CAPACITY + 1);
    let worker_id = cluster.admit(&worker).await;
    cluster.place_provision(&worker, 7).await;

    eventually("the reconnect to re-push a full desired set", async || {
        worker.sessions().len() >= 2 && worker.assignments().len() >= 2
    })
    .await;

    let sessions = worker.sessions();
    assert_eq!(
        sessions[0].term_id, sessions[1].term_id,
        "a reconnect keeps the controller's term — only recovery re-mints it",
    );

    let assignments = worker.assignments();
    assert_eq!(assignments[0].scope_id, 7);
    assert_eq!(assignments[1].scope_id, 7);
    assert!(
        assignments[1].assignment_version > assignments[0].assignment_version,
        "assignment versions never rewind across sessions",
    );

    assert!(
        cluster.heartbeat(&worker, worker_id).await.is_ok(),
        "a broken stream is not a membership change (§5.2)",
    );

    cluster.stop().await;
}

#[tokio::test]
async fn worker_shutdown_removes_row() {
    let cluster = Cluster::start().await;
    let worker = FakeWorker::start().await;

    let worker_id = cluster.admit(&worker).await;
    cluster.place_provision(&worker, 7).await;

    worker.emit(WireResponse::Shutdown(pb::worker::Shutdown {}));

    eventually("the graceful leave to remove the row", async || {
        cluster
            .heartbeat(&worker, worker_id)
            .await
            .is_err_and(|status| status.code() == Code::NotFound)
    })
    .await;
    assert_eq!(
        worker.sessions().len(),
        1,
        "a worker that left gracefully is not retried",
    );

    cluster.stop().await;
}

#[tokio::test]
async fn apply_reaches_provisioning_and_drop_deletes_the_rows() {
    let cluster = Cluster::start().await;

    let committed = cluster
        .apply(7, CreateType::Background, false)
        .await
        .expect("a well-formed create is admitted");
    cluster.assert_rows_survive(7).await;

    cluster
        .drop_pipeline(7)
        .await
        .expect("a known pipeline can be dropped");

    let err = cluster
        .apply(7, CreateType::Background, false)
        .await
        .expect_err("the dropped legacy id stays reserved");
    assert_eq!(err.code(), Code::AlreadyExists);
    let created = cluster
        .apply(8, CreateType::Background, false)
        .await
        .expect("an unused id is admitted after the drop");
    assert!(
        created > committed,
        "each committed apply bumps the revision"
    );

    cluster.stop().await;
}

#[tokio::test]
async fn dropping_an_unknown_pipeline_is_not_found() {
    let cluster = Cluster::start().await;

    let status = cluster
        .drop_pipeline(404)
        .await
        .expect_err("there is no such pipeline");

    assert_eq!(status.code(), Code::NotFound);

    cluster.stop().await;
}

#[tokio::test]
async fn foreground_blocks_until_the_worker_reports_completed() {
    let cluster = Cluster::start().await;
    let worker = FakeWorker::start().await;
    cluster.admit(&worker).await;

    // Background first, so the pipeline is durably `Provisioning` before the
    // Foreground call joins it — no race between the two legs. Provision so
    // `render` emits AssignTasks and the fake worker has a response sender.
    cluster.place_provision(&worker, 7).await;

    let blocked = cluster.spawn_foreground(7);

    tokio::time::sleep(SETTLE).await;
    assert!(
        !blocked.is_finished(),
        "Foreground returns at `ready`, not at `acked`",
    );

    worker.emit(completed(7));

    blocked
        .await
        .expect("the task does not panic")
        .expect("a Completed report resolves the waiter");

    // The phase is durably terminal: a fresh Foreground join returns at once.
    cluster
        .apply(7, CreateType::Foreground, true)
        .await
        .expect("an already-Ready pipeline resolves from the snapshot");

    cluster.stop().await;
}

#[tokio::test]
async fn failed_report_sets_failed_and_deletes_nothing() {
    let cluster = Cluster::start().await;
    let worker = FakeWorker::start().await;
    cluster.admit(&worker).await;
    cluster.place_provision(&worker, 7).await;

    let blocked = cluster.spawn_foreground(7);

    tokio::time::sleep(SETTLE).await;
    worker.emit(scope_failed(7));

    let status = blocked
        .await
        .expect("the task does not panic")
        .expect_err("a failed scope is not a successful create");
    assert_eq!(status.code(), Code::Aborted);

    // Failure after acceptance deletes nothing (§10.2 unwind asymmetry).
    cluster.assert_rows_survive(7).await;

    cluster.stop().await;
}

#[tokio::test]
async fn restart_reloads_desired_state_and_redials() {
    let catalog = TempCatalog::new("restart");
    let worker = FakeWorker::start().await;

    let first = Cluster::start_on(catalog.backend()).await;
    let worker_id = first.admit(&worker).await;
    first
        .apply(7, CreateType::Background, false)
        .await
        .expect("the create is admitted");
    first.stop().await;

    let second = Cluster::start_on(catalog.backend()).await;

    // Desired state survived the process: the pipeline is still registered.
    second.assert_rows_survive(7).await;

    // Membership did not (D9): the worker's cue to re-register is NOT_FOUND.
    assert_eq!(
        second
            .heartbeat(&worker, worker_id)
            .await
            .expect_err("the in-memory registry restarted empty")
            .code(),
        Code::NotFound,
    );

    second.admit(&worker).await;
    let sessions = worker.sessions();
    assert_ne!(
        sessions[0].term_id,
        sessions[sessions.len() - 1].term_id,
        "a term is minted per recovery, and a restart is a recovery (D12)",
    );

    second.stop().await;
}

#[tokio::test]
async fn provision_pipeline_is_assigned_to_an_activated_worker() {
    let cluster = Cluster::start().await;
    let worker = FakeWorker::start().await;
    cluster.admit(&worker).await;

    cluster.place_provision(&worker, 7).await;

    eventually("the provision assignment", async || {
        !worker.assignments().is_empty()
    })
    .await;

    let assignment = &worker.assignments()[0];
    assert_eq!(assignment.scope_id, 7);
    assert_eq!(assignment.specs.len(), 1);
    assert_eq!(assignment.specs[0].spec_id, 700);
    assert_eq!(assignment.specs[0].instances.len(), 1);
    assert_eq!(
        assignment.specs[0].instances[0].task_id,
        700u64 << 32,
        "TaskId packing is spec_id in the high 32 bits"
    );

    cluster.stop().await;
}

#[tokio::test]
async fn shutdown_stops_the_server_before_the_loop() {
    let cluster = Cluster::start().await;
    let worker = FakeWorker::start().await;
    let worker_id = cluster.admit(&worker).await;
    let mut control = cluster.control();

    // `stop` asserts the whole teardown joins within PATIENCE: the server first,
    // then the sweeper, then the loop (§3.1 reverse construction order).
    cluster.stop().await;

    assert!(
        control
            .heartbeat(pb::control::HeartbeatRequest { worker_id })
            .await
            .is_err(),
        "the listener is gone once run() returns",
    );
}

#[tokio::test]
async fn a_late_failure_after_ready_still_settles_waiters() {
    let cluster = Cluster::start().await;
    let worker = FakeWorker::start().await;
    cluster.admit(&worker).await;

    cluster.place_provision(&worker, 7).await;
    worker.emit(completed(7));
    cluster
        .apply(7, CreateType::Foreground, true)
        .await
        .expect("Completed flips the pipeline to Ready");

    let joined = cluster.spawn_foreground(7);
    worker.emit(scope_failed(7));

    timeout(Duration::from_secs(2), joined)
        .await
        .expect("a late failure must not strand the joined caller until its deadline")
        .expect("the task does not panic")
        .expect("an already-Ready join stays Ready, not Failed");

    cluster
        .apply(7, CreateType::Foreground, true)
        .await
        .expect("the phase stays Ready");

    cluster.stop().await;
}

#[tokio::test]
async fn unwind_and_drop_settle_waiters_as_failed() {
    let cluster = Cluster::start().await;

    cluster
        .apply(7, CreateType::Background, false)
        .await
        .expect("the create is admitted");

    let joined = cluster.spawn_foreground(7);
    tokio::time::sleep(SETTLE).await;
    assert!(
        !joined.is_finished(),
        "Foreground is waiting on Ready when the drop lands",
    );

    cluster
        .drop_pipeline(7)
        .await
        .expect("a known pipeline can be dropped");

    let status = timeout(Duration::from_secs(2), joined)
        .await
        .expect("a committed delete settles waiters before the deadline")
        .expect("the task does not panic")
        .expect_err("a deleted pipeline cannot become Ready");
    assert_eq!(status.code(), Code::Aborted);

    cluster.stop().await;
}

#[tokio::test]
async fn restart_keeps_provisioning_rows_and_reopens() {
    let catalog = TempCatalog::new("provisioning-restart");

    let first = Cluster::start_on(catalog.backend()).await;
    first
        .apply(7, CreateType::Background, false)
        .await
        .expect("the create is admitted");
    first.stop().await;

    {
        let store = SqlJobSpecStore::connect(catalog.backend())
            .await
            .expect("the file-backed catalog reopens after the controller stops");
        let doc = store
            .namespace(Namespace::Org(OrgId::new(ORG)))
            .await
            .expect("the namespace survived");
        let pipeline = doc
            .pipelines
            .get(&PipelineId::new(7))
            .expect("the pipeline survived");
        assert_eq!(pipeline.phase, ProvisionPhase::Provisioning);
        assert!(
            !doc.specs.is_empty(),
            "restart must not garbage-collect specs of a Provisioning pipeline",
        );
    }

    let second = Cluster::start_on(catalog.backend()).await;
    second.assert_rows_survive(7).await;
    second
        .apply(8, CreateType::Background, false)
        .await
        .expect("admission reopens after recovery");
    second.stop().await;
}

fn is_stop_assignment(assign: &pb::worker::AssignTasks) -> bool {
    assign.specs.is_empty()
        && assign.task_ids_to_ack.is_empty()
        && assign
            .desired_set
            .as_ref()
            .is_some_and(|set| set.task_ids.is_empty())
}

#[tokio::test]
async fn discovery_binds_sink_and_places_p_mod_n() {
    let log = Arc::new(MemLog::new(4));
    let cluster = Cluster::start_with_discovery(log.clone()).await;
    let worker = FakeWorker::start().await;
    cluster.admit(&worker).await;

    let spec = sink_spec_n(7, 2);
    cluster
        .apply_spec(7, &spec)
        .await
        .expect("the create is admitted");

    tokio::time::sleep(TEST_TICK * 8).await;
    assert!(
        worker
            .assignments()
            .iter()
            .all(|assign| assign.scope_id != 7 || is_stop_assignment(assign)),
        "a missing topic must leave the spec AwaitingBinding"
    );

    log.create_stream("stream.output.acme.7");

    eventually("discovery places a bound sink spec", async || {
        worker.assignments().iter().any(|assign| {
            assign.scope_id == 7 && !is_stop_assignment(assign) && !assign.specs.is_empty()
        })
    })
    .await;

    let assign = latest_running_assign(&worker, 7);
    let instances = &assign.specs[0].instances;
    assert_eq!(instances.len(), 2);
    let mut seen = Vec::new();
    for inst in instances {
        for &partition in &inst.partitions {
            assert_eq!(
                partition % 2,
                inst.instance_idx,
                "stage 2 stays partition_id % n"
            );
            seen.push(partition);
        }
    }
    seen.sort_unstable();
    assert_eq!(seen, vec![0, 1, 2, 3]);

    let doc = cluster
        .store
        .namespace(Namespace::Org(OrgId::new(ORG)))
        .await
        .expect("namespace");
    assert_eq!(
        doc.partition_bindings.get(&SpecId::new(700)),
        Some(&vec![
            PartitionId::new(0),
            PartitionId::new(1),
            PartitionId::new(2),
            PartitionId::new(3)
        ])
    );

    cluster.stop().await;
}

#[tokio::test]
async fn identical_tick_does_not_push() {
    let cluster = Cluster::start().await;
    let worker = FakeWorker::start().await;
    cluster.admit(&worker).await;
    cluster.place_provision(&worker, 7).await;

    tokio::time::sleep(TEST_TICK * 5).await;
    let n = worker.assignments().len();
    assert!(n >= 1, "the first pass must push");
    tokio::time::sleep(TEST_TICK * 20).await;
    assert_eq!(
        worker.assignments().len(),
        n,
        "unchanged desired+inventory must not re-push"
    );

    cluster.stop().await;
}

#[tokio::test]
async fn vanished_scope_pushes_empty_desired_set() {
    let cluster = Cluster::start().await;
    let worker = FakeWorker::start().await;
    cluster.admit(&worker).await;
    cluster.place_provision(&worker, 7).await;

    tokio::time::sleep(TEST_TICK * 5).await;
    assert!(
        worker
            .assignments()
            .iter()
            .any(|assign| assign.scope_id == 7 && !is_stop_assignment(assign)),
        "AppliedPlan must observe the scope before it vanishes"
    );

    cluster
        .drop_pipeline(7)
        .await
        .expect("a known pipeline can be dropped");

    eventually(
        "an empty desired_set stop for the vanished scope",
        async || {
            worker
                .assignments()
                .iter()
                .any(|assign| assign.scope_id == 7 && is_stop_assignment(assign))
        },
    )
    .await;

    cluster.stop().await;
}

#[tokio::test]
async fn ack_promotes_to_applied() {
    let cluster = Cluster::start().await;
    let worker = FakeWorker::start().await;
    cluster.admit(&worker).await;
    worker.handler.hold_acks();
    cluster.place_provision(&worker, 7).await;

    let first = worker.assignments().len();
    eventually(
        "re-push while the first assignment is unacked",
        async || worker.assignments().len() > first,
    )
    .await;

    worker.handler.resume_acks();
    tokio::time::sleep(TEST_TICK * 5).await;
    let after_ack = worker.assignments().len();
    tokio::time::sleep(TEST_TICK * 20).await;
    assert_eq!(
        worker.assignments().len(),
        after_ack,
        "after ack, identical re-render is a no-op"
    );

    cluster.stop().await;
}

#[tokio::test]
async fn recover_clears_applied() {
    let catalog = TempCatalog::new("recover-applied");
    let worker = FakeWorker::start().await;

    let first = Cluster::start_on(catalog.backend()).await;
    first.admit(&worker).await;
    first.place_provision(&worker, 7).await;
    tokio::time::sleep(TEST_TICK * 5).await;
    let before_restart = worker.assignments().len();
    first.stop().await;

    let second = Cluster::start_on(catalog.backend()).await;
    second.admit(&worker).await;
    eventually("recover diffs against empty and re-pushes", async || {
        worker.assignments().len() > before_restart
    })
    .await;

    second.stop().await;
}

#[tokio::test]
async fn first_provisioning_pass_still_places() {
    let cluster = Cluster::start().await;
    let worker = FakeWorker::start().await;
    cluster.admit(&worker).await;

    cluster.place_provision(&worker, 7).await;

    eventually("first bootstrap places a singleton", async || {
        worker.assignments().iter().any(|assign| {
            assign.scope_id == 7
                && !is_stop_assignment(assign)
                && assign.specs.len() == 1
                && assign.specs[0].instances.len() == 1
        })
    })
    .await;

    cluster.stop().await;
}

#[tokio::test]
async fn failed_pipeline_is_not_retried_on_inventory_change() {
    let cluster = Cluster::start().await;
    let worker = FakeWorker::start().await;
    cluster.admit(&worker).await;
    cluster.place_provision(&worker, 7).await;

    let joined = cluster.spawn_foreground(7);
    tokio::time::sleep(SETTLE).await;
    worker.emit(scope_failed(7));
    joined
        .await
        .expect("the task does not panic")
        .expect_err("Failed is the worker's verdict");
    cluster.assert_rows_survive(7).await;

    let other = FakeWorker::start().await;
    cluster.admit_with_slots(&other, 100).await;
    tokio::time::sleep(TEST_TICK * 20).await;

    assert!(
        other
            .assignments()
            .iter()
            .all(|assign| assign.scope_id != 7 || is_stop_assignment(assign)),
        "Failed has no retry policy yet; a new worker must not pick the pipeline up"
    );

    cluster.stop().await;
}

#[tokio::test]
async fn drop_of_frozen_scope_still_stops() {
    let cluster = Cluster::start().await;
    let worker = FakeWorker::start().await;
    cluster.admit(&worker).await;
    cluster.place_provision(&worker, 7).await;
    tokio::time::sleep(TEST_TICK * 5).await;

    cluster
        .drop_pipeline(7)
        .await
        .expect("a known pipeline can be dropped");

    eventually(
        "drop of a frozen Provisioning scope still yields empty desired_set",
        async || {
            worker
                .assignments()
                .iter()
                .any(|assign| assign.scope_id == 7 && is_stop_assignment(assign))
        },
    )
    .await;

    cluster.stop().await;
}

#[tokio::test]
async fn p1311_a_leader_sends_its_fence_epoch_on_init() {
    // `run` is the product path: only there does the store hold a fence.
    let listen = free_loopback();
    let mut config = Config::new(CatalogStoreBackend::Mem, listen);
    config.secrets = control_secrets();
    let shutdown = CancellationToken::new();
    let controller = tokio::spawn(run(config, shutdown.clone()));
    let store = SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
        .await
        .expect("an in-memory catalog always connects");
    // Until it leads, this port answers health only (D2).
    eventually("the controller to lead", async || {
        let request = tonic_health::pb::HealthCheckRequest {
            service: stair_control::pb::control::stair_control_server::SERVICE_NAME.to_owned(),
        };
        let health = HealthClient::new(connect(listen).await)
            .check(request)
            .await;
        health.is_ok_and(|h| h.into_inner().status == i32::from(ServingStatus::Serving))
    })
    .await;
    let cluster = Cluster {
        listen,
        channel: connect(listen).await,
        shutdown,
        controller,
        store: Arc::new(store),
    };
    let worker = FakeWorker::start().await;

    cluster.admit(&worker).await;

    assert!(worker.sessions()[0].term_seq > 0);
    cluster.stop().await;
}

#[tokio::test]
async fn p1311_a_live_worker_registers_again_with_a_new_controller() {
    let first = Cluster::start().await;
    let (listen, store) = (first.listen, Arc::clone(&first.store));
    let worker = LiveWorker::start(listen).await;
    let task_id = provision_task_id(7);
    let starts = || {
        let log = worker.log();
        log.iter()
            .filter(|entry| matches!(entry, SlotLog::Start(id) if *id == task_id))
            .count()
    };
    first.apply_and_bind_sink(7, &[0]).await;
    eventually("the first controller to place the task", async || {
        starts() == 1
    })
    .await;
    first.stop().await;

    let second = Cluster::start_at(listen, store).await;
    eventually("the second controller to place it again", async || {
        starts() == 2
    })
    .await;

    worker.stop().await;
    second.stop().await;
}

#[tokio::test]
async fn drop_pipeline_stops_worker_slots() {
    let cluster = Cluster::start().await;
    let worker = LiveWorker::start(cluster.listen).await;
    let task_id = provision_task_id(7);

    cluster.apply_and_bind_sink(7, &[0]).await;

    eventually("the worker to start the provision slot", async || {
        worker
            .log()
            .iter()
            .any(|entry| matches!(entry, SlotLog::Start(id) if *id == task_id))
    })
    .await;
    eventually("the provision slot to be running", async || {
        worker
            .log()
            .iter()
            .any(|entry| matches!(entry, SlotLog::Run(id) if *id == task_id))
    })
    .await;

    cluster
        .drop_pipeline(7)
        .await
        .expect("a known pipeline can be dropped");

    eventually(
        "desired_set removal to stop the slot (Unassigned)",
        async || {
            if let Some(reason) = worker.log().iter().find_map(|entry| match entry {
                SlotLog::Stop(id, reason) if *id == task_id => Some(*reason),
                _ => None,
            }) {
                assert_eq!(
                    reason,
                    StopReason::Unassigned,
                    "stop must be desired_set removal, not DropScope or reconnect"
                );
                true
            } else {
                false
            }
        },
    )
    .await;

    worker.stop().await;
    cluster.stop().await;
}

#[tokio::test]
async fn drop_unknown_or_already_gone_is_idempotent() {
    let cluster = Cluster::start().await;
    let worker = FakeWorker::start().await;
    cluster.admit(&worker).await;

    let unknown = cluster
        .drop_pipeline(404)
        .await
        .expect_err("there is no such pipeline");
    assert_eq!(unknown.code(), Code::NotFound);
    assert!(
        worker.assignments().is_empty(),
        "an unknown drop must not invent AssignTasks"
    );

    cluster.place_provision(&worker, 7).await;
    cluster
        .drop_pipeline(7)
        .await
        .expect("a known pipeline can be dropped");

    eventually(
        "an empty desired_set stop for the dropped pipeline",
        async || {
            worker
                .assignments()
                .iter()
                .any(|assign| assign.scope_id == 7 && is_stop_assignment(assign))
        },
    )
    .await;

    // Ack of the empty set must land in AppliedPlan before we count, or the
    // second drop's fall-through reconcile would re-push the same stop.
    tokio::time::sleep(TEST_TICK * 5).await;
    let n = worker.assignments().len();

    let gone = cluster
        .drop_pipeline(7)
        .await
        .expect_err("a deleted pipeline is gone");
    assert_eq!(gone.code(), Code::NotFound);

    tokio::time::sleep(TEST_TICK * 20).await;
    assert_eq!(
        worker.assignments().len(),
        n,
        "a second drop must not storm AssignTasks"
    );

    cluster.stop().await;
}

#[tokio::test]
async fn deferred_stays_provisioning_and_reassigns() {
    let cluster = Cluster::start().await;
    let worker = FakeWorker::start().await;
    cluster.admit(&worker).await;
    cluster.place_provision(&worker, 7).await;

    let blocked = cluster.spawn_foreground(7);
    tokio::time::sleep(SETTLE).await;
    let before = worker.assignments().len();

    worker.emit(deferred(7));

    tokio::time::sleep(SETTLE).await;
    assert!(
        !blocked.is_finished(),
        "Deferred must not resolve Foreground as Ready"
    );

    eventually("a new assignment after Deferred unplace", async || {
        worker.assignments().len() > before
    })
    .await;

    worker.emit(completed(7));
    blocked
        .await
        .expect("the task does not panic")
        .expect("Completed after Deferred reaches Ready");

    cluster.stop().await;
}

#[tokio::test]
async fn retryable_failure_reassigns_after_backoff() {
    let cluster = Cluster::start().await;
    let worker = FakeWorker::start().await;
    cluster.admit(&worker).await;
    cluster.place_provision(&worker, 7).await;
    tokio::time::sleep(TEST_TICK * 5).await;

    let before = worker
        .assignments()
        .iter()
        .filter(|assign| assign.scope_id == 7 && !is_stop_assignment(assign))
        .count();
    worker.emit(scope_failed_hint(7, pb::worker::RetryHint::Retryable));

    eventually("Retryable re-assigns after backoff", async || {
        worker
            .assignments()
            .iter()
            .filter(|assign| assign.scope_id == 7 && !is_stop_assignment(assign))
            .count()
            > before
    })
    .await;

    worker.emit(completed(7));
    tokio::time::sleep(SETTLE).await;
    cluster
        .apply(7, CreateType::Foreground, true)
        .await
        .expect("Completed after Retryable reaches Ready");

    cluster.stop().await;
}

#[tokio::test]
async fn permanent_failure_is_not_a_hot_retry() {
    let cluster = Cluster::start().await;
    let worker = FakeWorker::start().await;
    cluster.admit(&worker).await;
    cluster.place_provision(&worker, 7).await;

    worker.emit(scope_failed_hint(7, pb::worker::RetryHint::Permanent));

    let status = cluster
        .apply(7, CreateType::Foreground, true)
        .await
        .expect_err("Permanent settles Failed");
    assert_eq!(status.code(), Code::Aborted);

    let n = worker.assignments().len();
    tokio::time::sleep(TEST_TICK * 20).await;
    assert_eq!(
        worker.assignments().len(),
        n,
        "Permanent must not re-assign on the reconcile tick"
    );

    cluster.stop().await;
}

#[tokio::test]
async fn ready_is_not_placed_until_replace() {
    let cluster = Cluster::start().await;
    let worker = FakeWorker::start().await;
    cluster.admit(&worker).await;

    cluster.place_provision(&worker, 7).await;

    worker.emit(completed(7));
    cluster
        .apply(7, CreateType::Foreground, true)
        .await
        .expect("Completed reaches Ready");

    let n = worker.assignments().len();
    tokio::time::sleep(TEST_TICK * 20).await;
    assert_eq!(
        worker.assignments().len(),
        n,
        "Ready must not be re-assigned"
    );

    let ready_rev = cluster
        .store
        .namespace(Namespace::Org(OrgId::new(ORG)))
        .await
        .expect("namespace")
        .revision
        .get();
    cluster
        .apply_spec_at(
            7,
            &sink_spec(7, CreateType::Background, false),
            Some(ready_rev),
        )
        .await
        .expect("Replace with matching revision");
    // Replace drops partition bindings with the old specs. Rebind so the
    // renderer has a SourceShape::bound and can place again.
    cluster
        .store
        .apply(
            Namespace::Org(OrgId::new(ORG)),
            None,
            JobSpecMutation::SetPartitionBinding {
                spec_id: SpecId::new(700),
                partitions: vec![PartitionId::new(0)],
            },
        )
        .await
        .expect("rebind after replace");

    eventually(
        "Replace moves Ready back to Provisioning and places",
        async || worker.assignments().len() > n,
    )
    .await;

    cluster.stop().await;
}

fn latest_running_assign(worker: &FakeWorker, scope: u32) -> pb::worker::AssignTasks {
    worker
        .assignments()
        .into_iter()
        .rev()
        .find(|assign| assign.scope_id == scope && !is_stop_assignment(assign))
        .expect("a running assignment")
}

#[tokio::test]
async fn handoff_holds_dest_until_task_stopped() {
    let cluster = Cluster::start().await;
    let source = FakeWorker::start().await;
    cluster.admit(&source).await;
    cluster.place_sink(&source, 7, &[0]).await;

    let first = latest_running_assign(&source, 7);
    let dest = FakeWorker::start().await;
    cluster.admit_with_slots(&dest, 8).await;

    eventually("source desired_set drops the moving task", async || {
        source
            .assignments()
            .iter()
            .any(|assign| assign.scope_id == 7 && is_stop_assignment(assign))
    })
    .await;

    tokio::time::sleep(TEST_TICK * 8).await;
    assert!(
        dest.assignments()
            .iter()
            .all(|assign| is_stop_assignment(assign) || assign.specs.is_empty()),
        "dest must not be named until TaskStopped"
    );

    let prev = first.task_ids_to_ack[0];
    source.emit(WireResponse::TaskStopped(pb::worker::TaskStopped {
        task_id: prev,
        scope_id: 7,
    }));

    eventually("dest is pushed after TaskStopped", async || {
        dest.assignments()
            .iter()
            .any(|assign| !is_stop_assignment(assign) && !assign.specs.is_empty())
    })
    .await;

    let placed = latest_running_assign(&dest, 7);
    assert!(!placed.specs.is_empty());

    cluster.stop().await;
}

#[tokio::test]
async fn dead_source_skips_handoff_wait() {
    let cluster = Cluster::start().await;
    let source = FakeWorker::start().await;
    cluster.admit(&source).await;
    cluster.place_sink(&source, 7, &[0]).await;

    let first = latest_running_assign(&source, 7);
    let dest = FakeWorker::start().await;
    cluster.admit_with_slots(&dest, 8).await;

    eventually("source is asked to stop the moving task", async || {
        source.assignments().iter().any(|assign| {
            assign.scope_id == 7 && assign.assignment_version > first.assignment_version
        })
    })
    .await;

    source.emit(WireResponse::Shutdown(pb::worker::Shutdown {}));

    eventually(
        "Dead source releases dest without TaskStopped",
        async || {
            dest.assignments()
                .iter()
                .any(|assign| !is_stop_assignment(assign) && !assign.specs.is_empty())
        },
    )
    .await;

    let placed = latest_running_assign(&dest, 7);
    assert!(!placed.specs.is_empty());

    cluster.stop().await;
}
