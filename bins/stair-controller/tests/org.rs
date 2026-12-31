// SPDX-License-Identifier: Apache-2.0
//! P7.11 D1 / V15 / V16: config + org listener + generated-client round trip.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use stair_bridge::{
    CONTROL_TOKEN_TABLE_API, CONTROL_TOKEN_WORKER, LakeLogKind, SecretName, SecretSource, SslMode,
};
use stair_catalog::{
    ApplyError, CatalogStoreBackend, CatalogUrl, Committed, JobSpecMutation, JobSpecStore, Limits,
    Namespace, OrgDocuments, OrgId, PipelineId, ProvisionPhase, Revision, SqlJobSpecStore,
};
use stair_control::pb::control::stair_control_server::SERVICE_NAME;
use stair_control::pb::org::stair_org_client::StairOrgClient;
use stair_control::pb::org::{ApplyOrgDocumentRequest, DropOrgRequest, PlanOrgDocumentRequest};
use stair_controller::ControllerCommand;
use stair_controller::config::{
    DEFAULT_ADMISSION_PERMITS, DEFAULT_COMMAND_MAILBOX_CAP, OrgDbAdmin, PasswordMode,
};
use stair_controller::{
    AdmissionGate, BootError, Config, Deployment, NoInstallHook, OrgConfig, StairOrgService,
    Tenancy, command, run_with, run_with_store,
};
use stair_rt::CancellationToken;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::Request;
use tonic::transport::{Channel, Endpoint, Server};
use tonic_health::pb::HealthCheckRequest;
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;

const ORG: &str = "acme";
const BY: &str = "test-user";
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

fn free_loopback() -> SocketAddr {
    std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|probe| probe.local_addr())
        .expect("a loopback port is available")
}

async fn mem_catalog() -> Arc<SqlJobSpecStore> {
    Arc::new(
        SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
            .await
            .expect("in-memory catalog"),
    )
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
        (CONTROL_TOKEN_WORKER, "worker-token"),
        (CONTROL_TOKEN_TABLE_API, "table-api-token"),
    ] {
        std::fs::write(dir.join(name), value).expect("secret file");
    }
    SecretSource::with_root(dir)
}

/// Boot a controller over `sql`.
fn boot(
    sql: &Arc<SqlJobSpecStore>,
    org: Option<SocketAddr>,
) -> (CancellationToken, JoinHandle<Result<(), BootError>>) {
    let mut config = Config::new(CatalogStoreBackend::Mem, free_loopback());
    config.secrets = control_secrets();
    config.org = org.map(|listen| OrgConfig { listen });
    config.reconcile_tick = Duration::from_secs(6);
    config.discovery_enabled = false;

    let shutdown = CancellationToken::new();
    let task = tokio::spawn(run_with_store(
        config,
        shutdown.clone(),
        Arc::clone(sql) as Arc<dyn JobSpecStore>,
        None,
        Some(Arc::clone(sql)),
    ));
    (shutdown, task)
}

async fn connect(addr: SocketAddr) -> Channel {
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).expect("a valid http uri");
    for _ in 0..100 {
        if let Ok(channel) = endpoint.connect().await {
            return channel;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the org server never accepted a connection on {addr}");
}

async fn assert_unbound(addr: SocketAddr) {
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).expect("a valid http uri");
    let attempt = tokio::time::timeout(Duration::from_millis(200), endpoint.connect()).await;
    assert!(
        !matches!(attempt, Ok(Ok(_))),
        "nothing should be served on {addr}"
    );
}

fn spawn_ack(mut rx: command::CommandReceiver, store: Arc<dyn JobSpecStore>) {
    tokio::spawn(async move {
        while let Some(cmd) = rx.recv().await {
            match cmd {
                ControllerCommand::ApplyPipeline {
                    ns,
                    pipeline_id,
                    acked,
                    permit,
                } => {
                    let result = settle(store.as_ref(), ns, pipeline_id)
                        .await
                        .map(|revision| Committed {
                            revision,
                            reserved: None,
                        });
                    let _ = acked.send(result);
                    drop(permit);
                }
                ControllerCommand::DropPipeline {
                    ns,
                    pipeline_id,
                    expected,
                    done,
                    ..
                } => {
                    let result = store
                        .apply(
                            ns,
                            expected,
                            JobSpecMutation::DeletePipeline { pipeline_id },
                        )
                        .await;
                    let _ = done.send(result);
                }
            }
        }
    });
}

async fn settle(
    store: &dyn JobSpecStore,
    ns: Namespace,
    pipeline_id: PipelineId,
) -> Result<Revision, ApplyError> {
    let doc = store
        .namespace(ns.clone())
        .await
        .ok_or(ApplyError::NotFound { pipeline_id })?;
    let phase = doc
        .pipelines
        .get(&pipeline_id)
        .map(|p| p.phase)
        .ok_or(ApplyError::NotFound { pipeline_id })?;
    let mut expected = Some(doc.revision);
    if phase == ProvisionPhase::Pending {
        let committed = store
            .apply(
                ns.clone(),
                expected,
                JobSpecMutation::SetProvisionPhase {
                    pipeline_id,
                    phase: ProvisionPhase::Provisioning,
                },
            )
            .await?;
        expected = Some(committed.revision);
    }
    let doc = store
        .namespace(ns.clone())
        .await
        .ok_or(ApplyError::NotFound { pipeline_id })?;
    if doc
        .pipelines
        .get(&pipeline_id)
        .is_some_and(|p| p.phase == ProvisionPhase::Provisioning)
    {
        return Ok(store
            .apply(
                ns,
                expected,
                JobSpecMutation::SetProvisionPhase {
                    pipeline_id,
                    phase: ProvisionPhase::Ready,
                },
            )
            .await?
            .revision);
    }
    Ok(doc.revision)
}

/// In-process org server for generated-client tests.
async fn serve_org(sql: &Arc<SqlJobSpecStore>) -> (SocketAddr, CancellationToken, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a loopback port is available");
    let addr = listener.local_addr().expect("bound");

    let store: Arc<dyn JobSpecStore> = Arc::clone(sql) as Arc<dyn JobSpecStore>;
    let (command_tx, command_rx) = command::mailbox(DEFAULT_COMMAND_MAILBOX_CAP);
    let gate = AdmissionGate::new(Arc::clone(&store), command_tx, DEFAULT_ADMISSION_PERMITS);
    gate.handle().mark_ready();
    spawn_ack(command_rx, Arc::clone(&store));
    let unlimited = Limits {
        per_creator: None,
        ceiling: None,
    };
    let org = StairOrgService::new(
        gate,
        store,
        Arc::clone(sql) as Arc<dyn stair_catalog::OrgDocuments>,
        Arc::clone(sql) as Arc<dyn stair_catalog::Deploys>,
    )
    .with_tenancy(Tenancy::MultiOrg(unlimited), None);
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let task = tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(org.into_server())
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), token.cancelled_owned())
            .await;
    });
    (addr, shutdown, task)
}

#[tokio::test]
async fn org_none_binds_nothing() {
    let sql = mem_catalog().await;
    let unbound = free_loopback();
    let (shutdown, _controller) = boot(&sql, None);

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_unbound(unbound).await;

    shutdown.cancel();
}

#[tokio::test]
async fn org_some_with_handle_serves() {
    let sql = mem_catalog().await;
    let org_listen = free_loopback();
    let (shutdown, _controller) = boot(&sql, Some(org_listen));

    let _channel = connect(org_listen).await;
    shutdown.cancel();
}

/// The wire path with no org database: a document that declares a table is
/// refused before any write, and `DropOrg` of an unknown org drops nothing.
#[tokio::test]
async fn apply_without_an_org_database_is_refused_and_drop_org_of_nothing_is_empty() {
    let sql = mem_catalog().await;
    let (addr, shutdown, _server) = serve_org(&sql).await;
    let channel = connect(addr).await;
    let mut org = StairOrgClient::new(channel);

    // Only `stair_demo` reaches the org-database check.
    let mut apply = Request::new(ApplyOrgDocumentRequest {
        org_id: "stair_demo".to_owned(),
        document: DEMO.to_owned(),
        by: BY.to_owned(),
        base_revision: None,
        deploy: false,
        source_destination: false,
        deploy_id: String::new(),
    });
    apply.set_timeout(Duration::from_secs(5));
    let status = org
        .apply_org_document(apply)
        .await
        .expect_err("no org database");
    assert_eq!(status.code(), tonic::Code::FailedPrecondition);
    assert_eq!(status.message(), "org database not configured");

    let dropped = org
        .drop_org(Request::new(DropOrgRequest {
            org_id: ORG.to_owned(),
            by: BY.to_owned(),
        }))
        .await
        .expect("DropOrg")
        .into_inner();
    assert!(dropped.dropped_pipeline_ids.is_empty());

    shutdown.cancel();
}

/// V23: the org port of a leader says it leads, to a probe with no token.
#[tokio::test]
async fn p1311_the_org_port_of_a_leader_answers_health() {
    let sql = mem_catalog().await;
    let org_listen = free_loopback();
    let (shutdown, _controller) = boot(&sql, Some(org_listen));

    let health = HealthClient::new(connect(org_listen).await)
        .check(HealthCheckRequest {
            service: SERVICE_NAME.to_owned(),
        })
        .await
        .expect("health needs no token")
        .into_inner();

    assert_eq!(health.status, ServingStatus::Serving as i32);
    shutdown.cancel();
}

/// Sends `token` as the bearer of every org call.
fn bearing(token: &'static str) -> impl FnMut(Request<()>) -> Result<Request<()>, tonic::Status> {
    move |mut request: Request<()>| {
        let header = format!("Bearer {token}").parse().expect("ascii header");
        request.metadata_mut().insert("authorization", header);
        Ok(request)
    }
}

fn drop_request() -> Request<DropOrgRequest> {
    let mut request = Request::new(DropOrgRequest {
        org_id: ORG.to_owned(),
        by: BY.to_owned(),
    });
    request.set_timeout(Duration::from_secs(5));
    request
}

/// P13.7 ticket 12a (SV3, SV4): the booted org listener refuses a call with no token or a
/// wrong token as `Unauthenticated` and the worker token as `PermissionDenied`, before any
/// handler runs; the Table API token reaches the handler.
#[tokio::test]
async fn org_identity_the_booted_org_service_admits_only_the_table_api_token() {
    let sql = mem_catalog().await;
    let org_listen = free_loopback();
    let (shutdown, _controller) = boot(&sql, Some(org_listen));
    let channel = connect(org_listen).await;

    let mut apply = Request::new(ApplyOrgDocumentRequest {
        org_id: ORG.to_owned(),
        document: DEMO.to_owned(),
        by: BY.to_owned(),
        base_revision: None,
        deploy: false,
        source_destination: false,
        deploy_id: String::new(),
    });
    apply.set_timeout(Duration::from_secs(5));
    let anonymous_apply = StairOrgClient::new(channel.clone())
        .apply_org_document(apply)
        .await
        .expect_err("no token");
    let anonymous = StairOrgClient::new(channel.clone())
        .drop_org(drop_request())
        .await
        .expect_err("no token");
    let wrong = StairOrgClient::with_interceptor(channel.clone(), bearing("marker-wrong-token"))
        .drop_org(drop_request())
        .await
        .expect_err("wrong token");
    let worker = StairOrgClient::with_interceptor(channel.clone(), bearing("worker-token"))
        .drop_org(drop_request())
        .await
        .expect_err("worker token");
    let table_api = StairOrgClient::with_interceptor(channel, bearing("table-api-token"))
        .drop_org(drop_request())
        .await;

    assert_eq!(anonymous_apply.code(), tonic::Code::Unauthenticated);
    assert_eq!(anonymous.code(), tonic::Code::Unauthenticated);
    assert_eq!(wrong.code(), tonic::Code::Unauthenticated);
    assert!(!wrong.message().contains("marker-wrong-token"));
    assert_eq!(worker.code(), tonic::Code::PermissionDenied);
    let dropped = table_api
        .expect("the Table API token is admitted")
        .into_inner();
    assert!(dropped.dropped_pipeline_ids.is_empty());
    let stored = stair_catalog::OrgDocuments::org_document(sql.as_ref(), &OrgId::new(ORG)).await;
    assert!(
        matches!(stored, Ok(None)),
        "a refused apply wrote a document"
    );

    shutdown.cancel();
}

/// A booted controller with an org database, whose org Postgres nothing answers for: only a
/// call that passes the tenancy gate would reach it.
fn boot_with_org_database(
    catalog: CatalogStoreBackend,
    org_listen: SocketAddr,
) -> (CancellationToken, JoinHandle<Result<(), BootError>>) {
    let mut config = Config::new(catalog, free_loopback());
    config.secrets = control_secrets();
    config.org = Some(OrgConfig { listen: org_listen });
    config.discovery_enabled = false;
    config.lake.log = LakeLogKind::Pg;
    config.org_db = Some(OrgDbAdmin {
        host: "127.0.0.1".to_owned(),
        port: free_loopback().port(),
        user: "owner".to_owned(),
        password: SecretName::parse("org-pg-password").expect("secret name"),
        ssl_mode: SslMode::Disabled,
        maintenance_database: "postgres".to_owned(),
        password_mode: PasswordMode::Verifier,
        deployment: Deployment::Cloud,
        credentials: None,
        install: Arc::new(NoInstallHook),
        lead: None,
    });

    let shutdown = CancellationToken::new();
    let task = tokio::spawn(run_with(
        config,
        Arc::new(NoInstallHook),
        None,
        None,
        shutdown.clone(),
    ));
    (shutdown, task)
}

/// P13.7 A4-D2: a controller booted as the open binaries boot it is single-org and reads the
/// catalog's binding.
#[tokio::test]
async fn single_org_a_booted_controller_refuses_an_org_it_is_not_bound_to() {
    let dir = std::env::temp_dir().join(format!("stair-single-org-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("catalog dir");
    let file = dir.join("catalog.db");
    let _ = std::fs::remove_file(&file);
    let url = CatalogUrl::parse(&format!("sqlite://{}?mode=rwc", file.display())).expect("url");
    let catalog = CatalogStoreBackend::Sql { url };
    let sql = SqlJobSpecStore::connect(catalog.clone())
        .await
        .expect("catalog");
    sql.put_org_document(&OrgId::new(ORG), None, "{}", "test")
        .await
        .expect("bind");
    drop(sql);

    let org_listen = free_loopback();
    let (shutdown, _controller) = boot_with_org_database(catalog, org_listen);
    let channel = connect(org_listen).await;
    let mut health = HealthClient::new(channel.clone());
    let request = HealthCheckRequest {
        service: SERVICE_NAME.to_owned(),
    };
    // A controller that does not lead yet accepts on this port and refuses every call.
    while !health
        .check(request.clone())
        .await
        .is_ok_and(|reply| reply.into_inner().status == ServingStatus::Serving as i32)
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let mut org = StairOrgClient::with_interceptor(channel, bearing("table-api-token"));
    let mut plan = Request::new(PlanOrgDocumentRequest {
        org_id: "beta".to_owned(),
        document: "{}".to_owned(),
        base_revision: None,
        deploy: false,
        source_destination: false,
    });
    plan.set_timeout(Duration::from_secs(5));

    let refused = org.plan_org_document(plan).await.expect_err("a second org");

    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    assert_eq!(refused.message(), "instance_bound: acme");
    shutdown.cancel();
}
