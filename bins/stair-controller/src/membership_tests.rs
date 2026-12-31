// SPDX-License-Identifier: Apache-2.0
use std::time::Instant;

use stair_catalog::{
    CatalogStoreBackend, InstanceBinding, JobSpecStore, Limits, OrgDocuments, OrgId,
    SqlJobSpecStore,
};
use stair_rt::CancellationToken;
use tokio::sync::mpsc;
use tokio::time::timeout;

use super::*;
use crate::command;
use crate::config::{
    DEFAULT_ADMISSION_PERMITS, DEFAULT_COMMAND_MAILBOX_CAP, DEFAULT_HEARTBEAT_INTERVAL,
    WORKER_TTL_HEARTBEATS,
};
use crate::registry::{WorkerRow, WorkerState, spawn_ttl_sweeper};

/// A request as the interceptor stamps it for a worker's bootstrap token.
fn prove<T>(request: &mut Request<T>, worker_id: u32, secret: &str) {
    let metadata = request.metadata_mut();
    let id = worker_id.to_string().parse().expect("ascii");
    metadata.insert("x-stair-worker-id", id);
    let secret = secret.parse().expect("ascii");
    metadata.insert("x-stair-worker-secret", secret);
}

fn as_worker<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request
        .extensions_mut()
        .insert(crate::credentials::CallerKind::Worker);
    request
}

/// One arrange for every membership case: a registry, the service over it,
/// and the loop's end of the event channel so a test can assert on what the
/// loop would (and would not) see.
///
/// The gate is real but idle — admission has its own matrix in
/// [`crate::admission`], and these cases only need it to exist.
struct Fixture {
    registry: Arc<WorkerRegistry>,
    events: WorkerEvents,
    event_rx: mpsc::Receiver<WorkerEvent>,
    service: StairControlService,
}

impl Fixture {
    async fn new() -> Self {
        Self::build(DEFAULT_HEARTBEAT_INTERVAL * WORKER_TTL_HEARTBEATS).await
    }

    async fn with_ttl(ttl: Duration) -> Self {
        Self::build(ttl).await
    }

    async fn build(ttl: Duration) -> Self {
        let registry = Arc::new(WorkerRegistry::new(ttl));
        let (events, event_rx) = WorkerEvents::channel();
        let store = Arc::new(
            SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
                .await
                .expect("an in-memory catalog always connects"),
        );
        let (command_tx, _command_rx) = command::mailbox(DEFAULT_COMMAND_MAILBOX_CAP);
        let service = StairControlService::new(
            Arc::clone(&registry),
            events.clone(),
            DEFAULT_HEARTBEAT_INTERVAL,
            AdmissionGate::new(
                Arc::clone(&store) as Arc<dyn JobSpecStore>,
                command_tx,
                DEFAULT_ADMISSION_PERMITS,
            ),
        );

        Self {
            registry,
            events,
            event_rx,
            service,
        }
    }

    async fn register(&self, host: &str, port: u32) -> pb::control::RegisterWorkerResponse {
        self.register_query(host, port, 0).await
    }

    /// The Lake flag on: the controller started with `STAIR_LAKE_ENGINE=on`.
    #[must_use]
    fn lake_engine(mut self) -> Self {
        self.service = self.service.with_lake_engine(true);
        self
    }

    /// The files flag on: the controller started with `STAIR_FILES=on`.
    #[must_use]
    fn files(mut self) -> Self {
        self.service = self.service.with_files(true);
        self
    }

    async fn register_query(
        &self,
        host: &str,
        port: u32,
        query_port: u32,
    ) -> pb::control::RegisterWorkerResponse {
        self.service
            .register_worker(as_worker(pb::control::RegisterWorkerRequest {
                host: Some(pb::common::HostAddress {
                    host: host.to_owned(),
                    port,
                }),
                slots: 4,
                resource_group: "default".to_owned(),
                version: "0.1.0".to_owned(),
                query_port,
            }))
            .await
            .expect("registration is always accepted for a valid host")
            .into_inner()
    }

    async fn activate(&self, worker_id: u32) -> Result<(), Status> {
        self.service
            .activate_worker(as_worker(pb::control::ActivateWorkerRequest { worker_id }))
            .await
            .map(|_| ())
    }

    /// A heartbeat for `worker_id` under the headers `(worker id, secret)`.
    async fn heartbeat(&self, worker_id: u32, proof: Option<(u32, &str)>) -> Result<(), Status> {
        let mut request = as_worker(pb::control::HeartbeatRequest { worker_id });
        if let Some((id, secret)) = proof {
            prove(&mut request, id, secret);
        }
        self.service.heartbeat(request).await.map(|_| ())
    }

    async fn set_schedulable(&self, worker_id: u32, schedulable: bool) -> Result<(), Status> {
        self.service
            .set_schedulable(as_worker(pb::control::SetSchedulableRequest {
                worker_id,
                schedulable,
            }))
            .await
            .map(|_| ())
    }

    /// Handlers emit before they return, so a pending event is already
    /// queued by the time a test looks.
    fn next_event(&mut self) -> Option<WorkerEvent> {
        self.event_rx.try_recv().ok()
    }

    fn row(&self, worker_id: u32) -> WorkerRow {
        self.registry
            .get(WorkerId::new(worker_id))
            .expect("row exists")
    }

    fn placement_ids(&self) -> Vec<u32> {
        self.registry
            .snapshot()
            .iter()
            .map(|row| row.worker_id.get())
            .collect()
    }
}

#[tokio::test]
async fn register_starts_as_starting() {
    let mut fx = Fixture::new().await;

    let registered = fx.register("worker-0", 6700).await;

    assert_eq!(registered.worker_id, 1);
    assert_eq!(
        registered.heartbeat_interval_millis,
        u64::try_from(DEFAULT_HEARTBEAT_INTERVAL.as_millis()).expect("fits u64")
    );
    assert_eq!(fx.row(1).state, WorkerState::Starting);
    assert_eq!(fx.next_event(), None);
    assert!(fx.placement_ids().is_empty());
}

#[tokio::test]
async fn activate_emits_event() {
    // Dialling on this event is slice B; slice A owns the transition.
    let mut fx = Fixture::new().await;
    let worker_id = fx.register("worker-0", 6700).await.worker_id;

    fx.activate(worker_id).await.expect("known worker");

    assert_eq!(fx.row(worker_id).state, WorkerState::Running);
    assert_eq!(
        fx.next_event(),
        Some(WorkerEvent::Activated(WorkerId::new(worker_id)))
    );
    assert_eq!(fx.placement_ids(), vec![worker_id]);

    // Idempotent: re-activating is not a second event.
    fx.activate(worker_id).await.expect("known worker");
    assert_eq!(fx.next_event(), None);
}

#[tokio::test]
async fn same_host_reregister_keeps_id() {
    let mut fx = Fixture::new().await;
    let first = fx.register("worker-0", 6700).await.worker_id;
    fx.activate(first).await.expect("known worker");
    assert_eq!(
        fx.next_event(),
        Some(WorkerEvent::Activated(WorkerId::new(first)))
    );

    let second = fx.register("worker-0", 6700).await.worker_id;

    assert_eq!(
        second, first,
        "rendezvous placement must not churn on a pod restart"
    );
    assert_eq!(fx.row(first).state, WorkerState::Starting);
    assert_eq!(
        fx.next_event(),
        Some(WorkerEvent::Expired(WorkerId::new(first))),
        "the previous pod's control stream is dead and must be dropped"
    );
}

#[tokio::test]
async fn heartbeat_bumps_ttl_only() {
    let mut fx = Fixture::new().await;
    let registered = fx.register("worker-0", 6700).await;
    let worker_id = registered.worker_id;
    fx.activate(worker_id).await.expect("known worker");
    let _ = fx.next_event();
    let before = fx.row(worker_id).expire_at;
    tokio::time::sleep(Duration::from_millis(2)).await;

    fx.heartbeat(worker_id, Some((worker_id, &registered.worker_secret)))
        .await
        .expect("known worker");

    let after = fx.row(worker_id);
    assert!(after.expire_at > before);
    assert_eq!(after.state, WorkerState::Running);
    assert_eq!(fx.next_event(), None);
}

#[tokio::test]
async fn heartbeat_unknown_worker_not_found() {
    let fx = Fixture::new().await;

    let status = fx
        .heartbeat(404, Some((404, "secret")))
        .await
        .expect_err("no such row");

    assert_eq!(status.code(), tonic::Code::NotFound);
}

#[tokio::test]
async fn p1311_a_heartbeat_without_the_workers_own_secret_is_not_found() {
    let fx = Fixture::new().await;
    let one = fx.register("worker-0", 6700).await;
    let other = fx.register("worker-1", 6700).await;
    let id = one.worker_id;

    for proof in [
        Some((id, "wrong")),
        Some((id, other.worker_secret.as_str())),
        None,
        // Another worker's own headers, and the message names this one.
        Some((other.worker_id, other.worker_secret.as_str())),
    ] {
        let refused = fx.heartbeat(id, proof).await;
        let code = refused.map_err(|status| status.code());
        assert_eq!(code, Err(tonic::Code::NotFound), "{proof:?}");
    }
    fx.heartbeat(id, Some((id, &one.worker_secret)))
        .await
        .expect("its own secret");
}

#[tokio::test]
async fn ttl_expiry_sweeps_and_notifies() {
    let ttl = Duration::from_millis(20);
    let mut fx = Fixture::with_ttl(ttl).await;
    let worker_id = fx.register("worker-0", 6700).await.worker_id;
    fx.activate(worker_id).await.expect("known worker");
    assert_eq!(
        fx.next_event(),
        Some(WorkerEvent::Activated(WorkerId::new(worker_id)))
    );

    let root = CancellationToken::new();
    let sweeper = spawn_ttl_sweeper(
        Arc::clone(&fx.registry),
        fx.events.clone(),
        Duration::from_millis(5),
        &root,
    );

    let expired = timeout(Duration::from_secs(5), fx.event_rx.recv())
        .await
        .expect("the sweeper must fire well within the timeout");

    assert_eq!(
        expired,
        Some(WorkerEvent::Expired(WorkerId::new(worker_id)))
    );
    assert!(fx.registry.get(WorkerId::new(worker_id)).is_none());

    // Exactly once: a removed row cannot expire again.
    tokio::time::sleep(ttl).await;
    assert_eq!(fx.next_event(), None);
    sweeper.shutdown().await.expect("sweeper joins cleanly");
}

#[tokio::test]
async fn set_schedulable_excludes_from_placement_snapshot() {
    let mut fx = Fixture::new().await;
    let worker_id = fx.register("worker-0", 6700).await.worker_id;
    fx.activate(worker_id).await.expect("known worker");
    let _ = fx.next_event();

    fx.set_schedulable(worker_id, false)
        .await
        .expect("known worker");

    assert!(fx.placement_ids().is_empty(), "cordon withholds work");
    assert_eq!(
        fx.registry.running().len(),
        1,
        "cordon must not withhold the control stream"
    );
    assert_eq!(fx.next_event(), None, "the reconcile tick covers cordons");
}

#[tokio::test]
async fn subscribe_is_not_part_of_phase_1() {
    let fx = Fixture::new().await;

    let Err(status) = fx
        .service
        .subscribe(Request::new(pb::control::SubscribeRequest { worker_id: 1 }))
        .await
    else {
        panic!("Subscribe has no body in Phase 1");
    };

    assert_eq!(status.code(), tonic::Code::Unimplemented);
}

// Kept honest: the sweeper's decision point is a parameter, so this asserts
// the same rule the sweeper applies without sleeping through a TTL.
#[test]
fn expire_before_removes_only_stale_rows() {
    let registry = WorkerRegistry::new(Duration::from_secs(5));
    let fresh = registry
        .register(
            HostAddress::new("worker-0", 6700),
            1,
            ResourceGroup::new("default"),
            "0.1.0".to_owned(),
        )
        .worker_id();

    assert!(registry.expire_before(Instant::now()).is_empty());
    assert_eq!(
        registry.expire_before(Instant::now() + Duration::from_secs(6)),
        vec![fresh]
    );
    assert!(registry.get(fresh).is_none());
}

fn declare_req() -> pb::control::DeclareLakehouseTableRequest {
    pb::control::DeclareLakehouseTableRequest::default()
}

#[tokio::test]
async fn declare_is_unimplemented() {
    let fx = Fixture::new().await;

    let err = fx
        .service
        .declare_lakehouse_table(Request::new(declare_req()))
        .await
        .expect_err("retired RPC");

    assert_eq!(err.code(), tonic::Code::Unimplemented);
}

async fn instance_config(fx: &Fixture) -> Result<pb::control::GetInstanceConfigResponse, Status> {
    fx.service
        .get_instance_config(Request::new(
            pb::control::GetInstanceConfigRequest::default(),
        ))
        .await
        .map(Response::into_inner)
}

#[tokio::test]
async fn lake_engine_flag_off_is_delivered_off_and_names_no_address() {
    let fx = Fixture::new().await;

    assert!(!fx.register_query("worker-0", 6700, 6800).await.lake_engine);

    let config = instance_config(&fx).await.expect("answers");
    assert!(!config.lake_engine);
    assert!(config.query_address.is_empty());
}

#[tokio::test]
async fn lake_engine_flag_on_reaches_the_worker_at_registration() {
    let fx = Fixture::new().await.lake_engine();

    assert!(fx.register_query("worker-0", 6700, 6800).await.lake_engine);
}

#[tokio::test]
async fn lake_engine_on_names_the_query_address_of_a_registered_worker() {
    let fx = Fixture::new().await.lake_engine();
    let worker_id = fx.register_query("worker-0", 6700, 6800).await.worker_id;
    fx.activate(worker_id).await.expect("activate");

    let config = instance_config(&fx).await.expect("answers");

    assert!(config.lake_engine);
    assert_eq!(config.query_address, "http://worker-0:6800");
}

#[tokio::test]
async fn lake_engine_on_is_unavailable_until_a_worker_serves_queries() {
    let fx = Fixture::new().await.lake_engine();
    assert_eq!(
        instance_config(&fx).await.expect_err("no worker").code(),
        tonic::Code::Unavailable
    );

    // A worker with no query port, and a worker still `Starting`, do not count.
    let silent = fx.register("worker-0", 6700).await.worker_id;
    fx.activate(silent).await.expect("activate");
    fx.register_query("worker-1", 6700, 6800).await;

    assert_eq!(
        instance_config(&fx).await.expect_err("no query").code(),
        tonic::Code::Unavailable
    );
}

#[tokio::test]
async fn single_org_tenancy_only_answers_with_no_query_worker() {
    let fx = Fixture::new().await.lake_engine();
    let request = pb::control::GetInstanceConfigRequest { tenancy_only: true };

    let config = fx
        .service
        .get_instance_config(Request::new(request))
        .await
        .expect("answers with no worker")
        .into_inner();

    assert!(!config.lake_engine && config.query_address.is_empty());
}

#[tokio::test]
async fn the_files_flag_rides_instance_config_with_the_lake_engine_off_or_on() {
    let off = Fixture::new().await.files();
    let config = instance_config(&off).await.expect("answers with no worker");
    assert!(config.files && !config.lake_engine);

    let on = Fixture::new().await.lake_engine().files();
    let worker_id = on.register_query("worker-0", 6700, 6800).await.worker_id;
    on.activate(worker_id).await.expect("activate");
    let config = instance_config(&on).await.expect("answers");
    assert!(config.files && config.lake_engine);

    // The Lake wait is unchanged: files add no new wait.
    let waiting = Fixture::new().await.lake_engine().files();
    assert_eq!(
        instance_config(&waiting)
            .await
            .expect_err("no worker")
            .code(),
        tonic::Code::Unavailable
    );
}

#[tokio::test]
async fn membership_worker_rpcs_refuse_the_table_api_and_an_unstamped_call() {
    let fx = Fixture::new().await;
    let registered = fx.register("w", 1).await;
    let worker_id = registered.worker_id;
    let from = |kind| {
        let mut request = Request::new(pb::control::HeartbeatRequest { worker_id });
        if let Some(kind) = kind {
            request.extensions_mut().insert(kind);
        }
        prove(&mut request, worker_id, &registered.worker_secret);
        request
    };

    for (kind, code) in [
        (
            Some(crate::credentials::CallerKind::TableApi),
            tonic::Code::PermissionDenied,
        ),
        (None, tonic::Code::Unauthenticated),
    ] {
        let refused = fx.service.heartbeat(from(kind)).await.expect_err("refused");
        assert_eq!(refused.code(), code);
    }
    assert!(
        fx.service
            .heartbeat(from(Some(crate::credentials::CallerKind::Worker)))
            .await
            .is_ok()
    );
}

// P13.7 A4-D9: the tenancy view the Table API reads.

#[tokio::test]
async fn single_org_boot_instance_config_reports_the_tenancy() {
    for lake in [false, true] {
        let sql = Arc::new(
            SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
                .await
                .expect("an in-memory catalog always connects"),
        );
        let binding: Arc<dyn InstanceBinding> = Arc::clone(&sql) as _;
        let mut fx = Fixture::new().await;
        if lake {
            fx = fx.lake_engine();
            let worker_id = fx.register_query("worker-0", 6700, 6800).await.worker_id;
            fx.activate(worker_id).await.expect("activate");
        }
        let over_limit = Arc::<AtomicBool>::default();
        let single = Some(Arc::clone(&binding));
        fx.service = fx
            .service
            .with_tenancy(Tenancy::SingleOrg, single, Arc::clone(&over_limit));
        let view = async |fx: &Fixture| {
            let reply = instance_config(fx).await.expect("answers");
            assert_eq!(reply.lake_engine, lake);
            (
                reply.single_org,
                reply.bound_org,
                reply.over_limit,
                reply.live_orgs,
            )
        };
        let names = |orgs: &[&str]| orgs.iter().map(|org| (*org).to_owned()).collect::<Vec<_>>();

        assert_eq!(view(&fx).await, (true, String::new(), false, names(&[])));

        for org in ["acme", "beta"] {
            let org = OrgId::new(org);
            let stored = sql.put_org_document(&org, None, "{}", "test").await;
            assert!(stored.expect("stores"));
            binding.bind(&org).await.expect("binds");
        }
        Tenancy::SingleOrg
            .settle_at_boot(binding.as_ref(), &over_limit)
            .await
            .expect("boots");
        let both = names(&["acme", "beta"]);
        assert_eq!(view(&fx).await, (true, "acme".to_owned(), true, both));

        let multi = Tenancy::MultiOrg(Limits {
            per_creator: Some(1),
            ceiling: Some(1),
        });
        fx.service = fx.service.with_tenancy(multi, Some(binding), over_limit);
        assert_eq!(view(&fx).await, (false, String::new(), false, names(&[])));
    }
}
