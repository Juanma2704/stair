// SPDX-License-Identifier: Apache-2.0
use std::num::NonZeroU32;

use stair_catalog::{
    BackendError, CatalogStoreBackend, Committed, DesiredState, JobSpecMutation, JobSpecStore,
    OrgId, Parallelism, PipelineId, PipelineKind, SinkRef, SpecId, SqlJobSpecStore, TaskSpec,
    TopicName,
};
use stair_rt::{CancellationToken, ServiceTask};

use super::*;
use crate::command::{CommandReceiver, mailbox};
use crate::r#loop::ControllerLoop;
use crate::planner::EmptyPlanner;
use crate::registry::{WorkerEvents, WorkerRegistry};

const ORG: &str = "acme";
const PIPELINE: u64 = 7;
/// Long enough that a loaded box does not flake a "this still blocks"
/// assertion, short enough to keep the suite quick.
const SETTLE: Duration = Duration::from_millis(120);

fn spec(create_type: CreateType, if_not_exists: bool) -> ApplySpec {
    ApplySpec {
        create_type,
        if_not_exists,
        parallelism: Parallelism::Partitioned(NonZeroU32::new(2).expect("nonzero")),
        specs: vec![SpecEntry {
            spec_id: 710,
            body: TaskSpec::Sink {
                stream: TopicName::new("stream.output.acme"),
                destination: SinkRef::new("warehouse"),
            },
            parallelism: None,
            input: None,
        }],
    }
}

fn apply_request(pipeline_id: u64, spec: &ApplySpec) -> pb::control::ApplyPipelineRequest {
    pb::control::ApplyPipelineRequest {
        org_id: ORG.to_owned(),
        pipeline_id,
        spec: spec.encode(),
        expected_revision: None,
    }
}

/// `task_spec.spec_id` is unique store-wide, so a case that creates more
/// than one pipeline must not reuse the default spec id.
fn request_for(pipeline_id: u64, create_type: CreateType) -> pb::control::ApplyPipelineRequest {
    let mut spec = spec(create_type, false);
    spec.specs[0].spec_id = u32::try_from(pipeline_id).expect("test ids fit") * 100;
    if let TaskSpec::Sink { stream, .. } = &mut spec.specs[0].body {
        *stream = TopicName::new(format!("stream.output.acme.{pipeline_id}"));
    }
    apply_request(pipeline_id, &spec)
}

fn drop_request(pipeline_id: u64) -> pb::control::DropPipelineRequest {
    pb::control::DropPipelineRequest {
        org_id: ORG.to_owned(),
        pipeline_id,
        expected_revision: None,
    }
}

fn namespace() -> Namespace {
    Namespace::Org(OrgId::new(ORG))
}

fn code(result: Result<Revision, AdmissionError>) -> Code {
    Status::from(result.expect_err("the request must fail")).code()
}

/// One arrange for the whole §13 admission matrix: a store, a gate over it,
/// and either a real reconcile loop draining the mailbox or the receiver
/// itself, when a test needs to observe what was enqueued.
struct Fixture {
    store: Arc<dyn JobSpecStore>,
    gate: Arc<AdmissionGate>,
    handle: AdmissionHandle,
    commands: Option<CommandReceiver>,
    root: CancellationToken,
    reconcile: Option<ServiceTask>,
}

impl Fixture {
    async fn new() -> Self {
        Self::build(4, 8, true).await
    }

    /// No loop: the test owns the mailbox receiver.
    async fn detached(permits: usize, mailbox_cap: usize) -> Self {
        Self::build(permits, mailbox_cap, false).await
    }

    async fn build(permits: usize, mailbox_cap: usize, run_loop: bool) -> Self {
        let sql = Arc::new(
            SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
                .await
                .expect("an in-memory catalog always connects"),
        );
        let store: Arc<dyn JobSpecStore> = Arc::clone(&sql) as Arc<dyn JobSpecStore>;
        let (command_tx, command_rx) = mailbox(mailbox_cap);
        let gate = Arc::new(AdmissionGate::new(Arc::clone(&store), command_tx, permits));
        let handle = gate.handle();
        let root = CancellationToken::new();

        let (commands, reconcile) = if run_loop {
            let (events, worker_events) = WorkerEvents::channel();
            // No membership in these cases: dropping the producer leaves
            // the loop's worker-event arm permanently disabled.
            drop(events);
            let task = ControllerLoop::new(
                Arc::clone(&store),
                Arc::new(WorkerRegistry::new(Duration::from_secs(15))),
                Box::new(EmptyPlanner),
                command_rx,
                worker_events,
                Duration::from_millis(25),
                handle.clone(),
            )
            .spawn(&root);
            (None, Some(task))
        } else {
            handle.mark_ready();
            (Some(command_rx), None)
        };

        let fixture = Self {
            store,
            gate,
            handle,
            commands,
            root,
            reconcile,
        };
        fixture.opened().await;
        fixture
    }

    /// Wait for the recovery bracket to reopen admission (§11).
    async fn opened(&self) {
        for _ in 0..500 {
            if self.handle.status() == QueueStatus::Ready {
                return;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        panic!("the recovery bracket never reopened admission");
    }

    async fn apply(&self, spec: &ApplySpec) -> Result<Revision, AdmissionError> {
        self.gate
            .apply_pipeline(apply_request(PIPELINE, spec), None)
            .await
    }

    async fn apply_within(
        &self,
        spec: &ApplySpec,
        budget: Duration,
    ) -> Result<Revision, AdmissionError> {
        self.gate
            .apply_pipeline(apply_request(PIPELINE, spec), Some(Instant::now() + budget))
            .await
    }

    async fn phase(&self, pipeline_id: u64) -> Option<ProvisionPhase> {
        let id = PipelineId::new(u32::try_from(pipeline_id).expect("test ids fit"));
        Some(
            self.store
                .namespace(namespace())
                .await?
                .pipelines
                .get(&id)?
                .phase,
        )
    }

    async fn stop(mut self) {
        self.root.cancel();
        if let Some(task) = self.reconcile.take() {
            task.shutdown().await.expect("the loop joins cleanly");
        }
    }
}

#[tokio::test]
async fn background_returns_after_the_acked_leg() {
    let fx = Fixture::new().await;

    let revision = fx
        .apply(&spec(CreateType::Background, false))
        .await
        .expect("a well-formed create is admitted");

    assert!(
        revision > Revision::new(1),
        "the acked leg is later than the committed leg",
    );
    assert_eq!(
        fx.phase(PIPELINE).await,
        Some(ProvisionPhase::Provisioning),
        "the acked leg is the loop advancing the phase",
    );

    fx.stop().await;
}

#[tokio::test]
async fn apply_registers_before_admit() {
    // One permit, already taken: the request must get past REGISTER and
    // park at ADMIT with its rows already visible.
    let fx = Fixture::build(1, 8, true).await;
    let held = Arc::clone(&fx.gate.permits)
        .acquire_owned()
        .await
        .expect("the semaphore is open");
    let gate = Arc::clone(&fx.gate);
    let pending = tokio::spawn(async move {
        gate.apply_pipeline(
            apply_request(PIPELINE, &spec(CreateType::Background, false)),
            None,
        )
        .await
    });

    tokio::time::sleep(SETTLE).await;
    assert_eq!(
        fx.phase(PIPELINE).await,
        Some(ProvisionPhase::Pending),
        "the row is durable while the request is still queued",
    );
    assert!(!pending.is_finished());

    drop(held);
    pending
        .await
        .expect("the task does not panic")
        .expect("the create completes once a permit frees");

    fx.stop().await;
}

#[tokio::test]
async fn a_permit_spans_register_to_acked_and_no_longer() {
    let fx = Fixture::build(1, 8, true).await;

    for pipeline_id in 1..=3 {
        fx.gate
            .apply_pipeline(request_for(pipeline_id, CreateType::Background), None)
            .await
            .expect("each create is admitted in turn");
    }

    assert_eq!(fx.gate.permits.available_permits(), 1);

    fx.stop().await;
}

#[tokio::test]
async fn apply_conflict_maps_to_aborted() {
    let fx = Fixture::new().await;
    let mut request = apply_request(PIPELINE, &spec(CreateType::Background, false));
    request.expected_revision = Some(9);

    let result = fx.gate.apply_pipeline(request, None).await;

    assert_eq!(code(result), Code::Aborted);
    assert_eq!(fx.phase(PIPELINE).await, None, "a conflict writes nothing");

    fx.stop().await;
}

#[tokio::test]
async fn a_duplicate_without_if_not_exists_is_already_exists() {
    let fx = Fixture::new().await;
    fx.apply(&spec(CreateType::Background, false))
        .await
        .expect("the first create is admitted");

    let second = fx.apply(&spec(CreateType::Background, false)).await;

    assert_eq!(code(second), Code::AlreadyExists);

    fx.stop().await;
}

#[tokio::test]
async fn expected_revision_replaces_specs_and_stays_provisioning() {
    let fx = Fixture::new().await;
    let revision = fx
        .apply(&spec(CreateType::Background, false))
        .await
        .expect("the first create is admitted");
    assert_eq!(fx.phase(PIPELINE).await, Some(ProvisionPhase::Provisioning));

    let mut req = apply_request(PIPELINE, &spec(CreateType::Background, false));
    req.expected_revision = Some(revision.get());
    fx.gate
        .apply_pipeline(req, None)
        .await
        .expect("matching expected_revision replaces specs");

    assert_eq!(
        fx.phase(PIPELINE).await,
        Some(ProvisionPhase::Provisioning),
        "Replace of a Provisioning pipeline must not leave the phase"
    );

    fx.stop().await;
}

#[tokio::test]
async fn if_not_exists_reopens_a_failed_pipeline() {
    let fx = Fixture::new().await;
    fx.apply(&spec(CreateType::Background, false))
        .await
        .expect("the first create is admitted");
    fx.store
        .apply(
            namespace(),
            None,
            JobSpecMutation::SetProvisionPhase {
                pipeline_id: PipelineId::new(u32::try_from(PIPELINE).expect("fits")),
                phase: ProvisionPhase::Failed,
            },
        )
        .await
        .expect("mark failed");
    assert_eq!(fx.phase(PIPELINE).await, Some(ProvisionPhase::Failed));

    fx.apply(&spec(CreateType::Background, true))
        .await
        .expect("if_not_exists on Failed must enqueue");
    tokio::time::sleep(SETTLE).await;
    assert_eq!(
        fx.phase(PIPELINE).await,
        Some(ProvisionPhase::Provisioning),
        "Failed + if_not_exists must reopen, not join"
    );

    fx.stop().await;
}

#[tokio::test]
async fn duplicate_apply_if_not_exists_waits_in_flight() {
    let fx = Fixture::new().await;
    fx.apply(&spec(CreateType::Background, false))
        .await
        .expect("the first create is admitted");

    let gate = Arc::clone(&fx.gate);
    let joined = tokio::spawn(async move {
        gate.apply_pipeline(
            apply_request(PIPELINE, &spec(CreateType::Foreground, true)),
            Some(Instant::now() + Duration::from_secs(10)),
        )
        .await
    });

    tokio::time::sleep(SETTLE).await;
    assert!(
        !joined.is_finished(),
        "a duplicate joins the in-flight pipeline instead of erroring",
    );

    fx.handle.resolve(PipelineId::new(7), PhaseOutcome::Ready);
    joined
        .await
        .expect("the task does not panic")
        .expect("the joined create resolves Ready");

    fx.stop().await;
}

#[tokio::test]
async fn foreground_blocks_until_the_waiter_resolves() {
    let fx = Fixture::new().await;
    let gate = Arc::clone(&fx.gate);
    let blocked = tokio::spawn(async move {
        gate.apply_pipeline(
            apply_request(PIPELINE, &spec(CreateType::Foreground, false)),
            Some(Instant::now() + Duration::from_secs(10)),
        )
        .await
    });

    tokio::time::sleep(SETTLE).await;
    assert!(!blocked.is_finished(), "Foreground returns at `ready`");

    fx.handle.resolve(PipelineId::new(7), PhaseOutcome::Failed);

    let result = blocked.await.expect("the task does not panic");
    assert_eq!(code(result), Code::Aborted, "a failed create is not Ok");
    assert_eq!(
        fx.phase(PIPELINE).await,
        Some(ProvisionPhase::Provisioning),
        "waking a waiter deletes nothing (§10.2)",
    );

    fx.stop().await;
}

#[tokio::test]
async fn a_settled_pipeline_resolves_its_waiter_from_the_snapshot() {
    // Register-before-snapshot: a create whose phase is already terminal
    // must not wait for an event that has already happened (D4 ordering 2).
    let fx = Fixture::new().await;
    fx.apply(&spec(CreateType::Background, false))
        .await
        .expect("the first create is admitted");
    fx.store
        .apply(
            namespace(),
            None,
            JobSpecMutation::SetProvisionPhase {
                pipeline_id: PipelineId::new(7),
                phase: ProvisionPhase::Ready,
            },
        )
        .await
        .expect("Provisioning -> Ready is legal");

    fx.apply_within(&spec(CreateType::Foreground, true), Duration::from_secs(10))
        .await
        .expect("an already-Ready pipeline resolves immediately");

    fx.stop().await;
}

#[tokio::test]
async fn foreground_without_a_deadline_is_rejected() {
    let fx = Fixture::new().await;

    let result = fx.apply(&spec(CreateType::Foreground, false)).await;

    assert_eq!(code(result), Code::InvalidArgument);

    fx.stop().await;
}

#[tokio::test]
async fn foreground_deadline_leaves_rows() {
    let fx = Fixture::new().await;

    let result = fx
        .apply_within(
            &spec(CreateType::Foreground, false),
            Duration::from_millis(60),
        )
        .await;

    assert_eq!(code(result), Code::DeadlineExceeded);
    let phase = fx.phase(PIPELINE).await.expect("the rows survive");
    assert!(
        matches!(
            phase,
            ProvisionPhase::Pending | ProvisionPhase::Provisioning
        ),
        "an expired deadline is a timeout, not a rollback: {phase:?}",
    );

    // ...and a re-apply rejoins the same pipeline rather than erroring.
    let rejoined = fx
        .apply_within(
            &spec(CreateType::Foreground, true),
            Duration::from_millis(60),
        )
        .await;
    assert_eq!(code(rejoined), Code::DeadlineExceeded);

    fx.stop().await;
}

#[tokio::test]
async fn blocked_rejects_apply_accepts_drop() {
    let fx = Fixture::new().await;
    fx.apply(&spec(CreateType::Background, false))
        .await
        .expect("the first create is admitted");

    fx.handle.mark_blocked(RECOVERING);

    let refused = fx.apply(&spec(CreateType::Background, true)).await;
    assert_eq!(code(refused), Code::Unavailable);

    fx.gate
        .drop_pipeline(drop_request(PIPELINE))
        .await
        .expect("drops are exempt from Blocked");
    assert_eq!(fx.phase(PIPELINE).await, None);

    fx.stop().await;
}

#[tokio::test]
async fn drop_deletes_rows_and_bumps_the_revision() {
    let fx = Fixture::new().await;
    let created = fx
        .apply(&spec(CreateType::Background, false))
        .await
        .expect("the create is admitted");

    let dropped = fx
        .gate
        .drop_pipeline(drop_request(PIPELINE))
        .await
        .expect("a known pipeline can be dropped");

    assert!(dropped > created);
    assert_eq!(fx.phase(PIPELINE).await, None);

    fx.stop().await;
}

#[tokio::test]
async fn dropping_an_unknown_pipeline_is_not_found() {
    let fx = Fixture::new().await;

    let result = fx.gate.drop_pipeline(drop_request(404)).await;

    assert_eq!(code(result), Code::NotFound);

    fx.stop().await;
}

#[tokio::test]
async fn a_stale_expected_revision_aborts_a_drop() {
    let fx = Fixture::new().await;
    fx.apply(&spec(CreateType::Background, false))
        .await
        .expect("the create is admitted");
    let mut request = drop_request(PIPELINE);
    request.expected_revision = Some(1);

    let result = fx.gate.drop_pipeline(request).await;

    assert_eq!(code(result), Code::Aborted);
    assert!(fx.phase(PIPELINE).await.is_some());

    fx.stop().await;
}

#[tokio::test]
async fn mailbox_backpressure_parks_the_handler() {
    // Depth one, nothing draining: the second request must park at the
    // send rather than fail — with its rows already committed.
    let mut fx = Fixture::detached(4, 1).await;
    let gate = Arc::clone(&fx.gate);
    let first = tokio::spawn(async move {
        gate.apply_pipeline(request_for(PIPELINE, CreateType::Background), None)
            .await
    });
    let gate = Arc::clone(&fx.gate);
    let second = tokio::spawn(async move {
        gate.apply_pipeline(request_for(8, CreateType::Background), None)
            .await
    });

    tokio::time::sleep(SETTLE).await;
    assert!(!first.is_finished() && !second.is_finished());
    assert_eq!(fx.phase(PIPELINE).await, Some(ProvisionPhase::Pending));
    assert_eq!(fx.phase(8).await, Some(ProvisionPhase::Pending));

    let commands = fx.commands.as_mut().expect("a detached fixture");
    for _ in 0..2 {
        let ControllerCommand::ApplyPipeline { acked, .. } =
            commands.recv().await.expect("a command was enqueued")
        else {
            panic!("expected an apply command");
        };
        acked
            .send(Ok(Committed {
                revision: Revision::new(9),
                reserved: None,
            }))
            .expect("the handler is still waiting");
    }

    for task in [first, second] {
        task.await
            .expect("the task does not panic")
            .expect("a parked handler completes, it does not error");
    }

    fx.stop().await;
}

#[tokio::test]
async fn an_ingest_task_spec_is_refused() {
    let fx = Fixture::new().await;
    let mut request = apply_request(PIPELINE, &spec(CreateType::Background, false));
    request.spec = serde_json::to_vec(&serde_json::json!({
        "create_type": "background",
        "if_not_exists": false,
        "parallelism": {"Partitioned": 2},
        "specs": [{
            "spec_id": 710,
            "body": {
                "Ingest": {
                    "topic": "acme.orders",
                    "parser": "json",
                    "produce_to": "acme.orders.parsed"
                }
            }
        }]
    }))
    .expect("retired Ingest JSON");
    let result = fx.gate.apply_pipeline(request, None).await;
    assert_eq!(code(result), Code::InvalidArgument);
    assert_eq!(
        *fx.store.snapshot().await,
        DesiredState::default(),
        "a refused Ingest spec writes nothing"
    );
    fx.stop().await;
}

#[tokio::test]
async fn two_sink_specs_sharing_a_topic_are_invalid() {
    let fx = Fixture::new().await;
    let mut spec = spec(CreateType::Background, false);
    spec.specs.push(SpecEntry {
        spec_id: 711,
        body: TaskSpec::Sink {
            stream: TopicName::new("stream.output.acme"),
            destination: SinkRef::new("warehouse"),
        },
        parallelism: None,
        input: None,
    });
    let result = fx.apply(&spec).await;
    assert_eq!(code(result), Code::InvalidArgument);
    fx.stop().await;
}

#[tokio::test]
async fn a_second_pipeline_cannot_reuse_a_source_topic() {
    let fx = Fixture::new().await;
    fx.apply(&spec(CreateType::Background, false))
        .await
        .expect("first pipeline");
    let mut second = spec(CreateType::Background, false);
    second.specs[0].spec_id = 800;
    let result = fx
        .gate
        .apply_pipeline(apply_request(8, &second), None)
        .await;
    assert_eq!(code(result), Code::InvalidArgument);
    fx.stop().await;
}

#[tokio::test]
async fn sink_and_batch_on_different_topics_still_fail_mixed_kinds() {
    let fx = Fixture::new().await;
    let mut spec = spec(CreateType::Background, false);
    spec.specs.push(SpecEntry {
        spec_id: 711,
        body: TaskSpec::Batch,
        parallelism: None,
        input: None,
    });
    let result = fx.apply(&spec).await;
    assert_eq!(code(result), Code::InvalidArgument);
    fx.stop().await;
}

#[tokio::test]
async fn two_sink_pipelines_on_different_topics_are_admitted() {
    let fx = Fixture::new().await;
    fx.apply(&spec(CreateType::Background, false))
        .await
        .expect("first sink");
    let sink = ApplySpec {
        create_type: CreateType::Background,
        if_not_exists: false,
        parallelism: Parallelism::Partitioned(NonZeroU32::new(2).expect("nonzero")),
        specs: vec![SpecEntry {
            spec_id: 800,
            body: TaskSpec::Sink {
                stream: TopicName::new("acme.output"),
                destination: SinkRef::new("warehouse"),
            },
            parallelism: None,
            input: None,
        }],
    };
    fx.gate
        .apply_pipeline(apply_request(8, &sink), None)
        .await
        .expect("sink on a different topic");
    fx.stop().await;
}

#[tokio::test]
async fn a_homogeneous_batch_pipeline_is_admitted() {
    let fx = Fixture::new().await;
    let spec = ApplySpec {
        create_type: CreateType::Background,
        if_not_exists: false,
        parallelism: Parallelism::Partitioned(NonZeroU32::new(2).expect("nonzero")),
        specs: vec![SpecEntry {
            spec_id: 710,
            body: TaskSpec::Batch,
            parallelism: None,
            input: Some(r#"{"workflows":[]}"#.to_owned()),
        }],
    };
    fx.apply(&spec).await.expect("batch pipeline");
    let doc = fx
        .store
        .namespace(namespace())
        .await
        .expect("namespace exists");
    let pipeline = doc
        .pipelines
        .get(&PipelineId::new(u32::try_from(PIPELINE).expect("fits")))
        .expect("pipeline stored");
    assert_eq!(pipeline.kind, PipelineKind::Batch);
    fx.stop().await;
}

/// The §13 rejection matrix: one arrange, one assert, many cases.
macro_rules! rejects {
    ($($name:ident: $mangle:expr;)+) => {$(
        #[tokio::test]
        async fn $name() {
            let fx = Fixture::new().await;
            let mangle: fn(&mut pb::control::ApplyPipelineRequest) = $mangle;
            let mut request = apply_request(PIPELINE, &spec(CreateType::Background, false));
            mangle(&mut request);

            let result = fx.gate.apply_pipeline(request, None).await;

            assert_eq!(code(result), Code::InvalidArgument);
            assert_eq!(
                *fx.store.snapshot().await,
                DesiredState::default(),
                "a rejected request writes nothing",
            );
            fx.stop().await;
        }
    )+};
}

rejects! {
    pipeline_zero_is_rejected: |req| req.pipeline_id = 0;
    an_oversized_pipeline_id_is_rejected: |req| req.pipeline_id = u64::from(u32::MAX) + 1;
    an_empty_org_is_rejected: |req| req.org_id = "  ".to_owned();
    a_malformed_spec_is_rejected: |req| req.spec = b"not json".to_vec();
    a_pipeline_without_specs_is_rejected: |req| {
        let mut spec = spec(CreateType::Background, false);
        spec.specs.clear();
        req.spec = spec.encode();
    };
    a_zero_spec_id_is_rejected: |req| {
        let mut spec = spec(CreateType::Background, false);
        spec.specs[0].spec_id = 0;
        req.spec = spec.encode();
    };
    duplicate_spec_ids_are_rejected: |req| {
        let mut spec = spec(CreateType::Background, false);
        let duplicate = spec.specs[0].clone();
        spec.specs.push(duplicate);
        req.spec = spec.encode();
    };
    mixed_spec_kinds_are_rejected: |req| {
        let mut spec = spec(CreateType::Background, false);
        spec.specs.push(SpecEntry {
            spec_id: 711,
            body: TaskSpec::Batch,
            parallelism: None,
            input: None,
        });
        req.spec = spec.encode();
    };
}

#[test]
fn every_catalog_error_has_a_deliberate_status() {
    let cases = [
        (
            ApplyError::RevisionConflict {
                expected: Revision::new(1),
                actual: Revision::new(2),
            },
            Code::Aborted,
        ),
        (
            ApplyError::AlreadyExists {
                pipeline_id: PipelineId::new(1),
            },
            Code::AlreadyExists,
        ),
        (
            ApplyError::NotFound {
                pipeline_id: PipelineId::new(1),
            },
            Code::NotFound,
        ),
        (
            ApplyError::IllegalTransition {
                from: ProvisionPhase::Pending,
                to: ProvisionPhase::Ready,
            },
            Code::FailedPrecondition,
        ),
        (
            ApplyError::Reserved {
                pipeline_id: PipelineId::new(1),
            },
            Code::AlreadyExists,
        ),
        (
            ApplyError::InvalidSpec {
                pipeline_id: PipelineId::new(1),
                spec_id: SpecId::new(200),
            },
            Code::InvalidArgument,
        ),
        (
            ApplyError::IdsExhausted { width: 5 },
            Code::ResourceExhausted,
        ),
    ];

    for (err, expected) in cases {
        assert_eq!(Status::from(AdmissionError::Catalog(err)).code(), expected);
    }
}

#[test]
fn a_backend_failure_never_reaches_the_client_verbatim() {
    let status = Status::from(AdmissionError::Catalog(ApplyError::Backend(
        BackendError::new("postgres://user:hunter2@db/stair is unreachable"),
    )));

    assert_eq!(status.code(), Code::Internal);
    assert_eq!(status.message(), OPAQUE_BACKEND);
}

#[test]
fn grpc_timeouts_parse_into_deadlines() {
    let mut metadata = MetadataMap::new();
    assert!(
        request_deadline(&metadata).is_none(),
        "no header, no deadline"
    );

    metadata.insert(GRPC_TIMEOUT, "10S".parse().expect("ascii"));
    let shorter = request_deadline(&metadata).expect("a parsed deadline");
    metadata.insert(GRPC_TIMEOUT, "20S".parse().expect("ascii"));
    let longer = request_deadline(&metadata).expect("a parsed deadline");
    assert!(longer > shorter);

    metadata.insert(GRPC_TIMEOUT, "nonsense".parse().expect("ascii"));
    assert!(request_deadline(&metadata).is_none());
}

#[test]
fn a_deadline_lands_before_the_transport_cancels_the_call() {
    let mut metadata = MetadataMap::new();
    metadata.insert(GRPC_TIMEOUT, "1000m".parse().expect("ascii"));

    let deadline = request_deadline(&metadata).expect("a parsed deadline");

    assert!(deadline < Instant::now() + Duration::from_millis(1000));
}

#[test]
fn phase_and_outcome_are_inverses() {
    for outcome in [PhaseOutcome::Ready, PhaseOutcome::Failed] {
        assert_eq!(PhaseOutcome::of(outcome.phase()), Some(outcome));
    }
    assert_eq!(PhaseOutcome::of(ProvisionPhase::Pending), None);
    assert_eq!(PhaseOutcome::of(ProvisionPhase::Provisioning), None);
}

#[test]
fn an_apply_spec_round_trips_through_canonical_json() {
    let original = spec(CreateType::Foreground, true);

    let decoded = ApplySpec::decode(&original.encode()).expect("its own encoding decodes");

    assert_eq!(decoded, original);
}

#[test]
fn an_unknown_spec_field_is_not_silently_ignored() {
    let err = ApplySpec::decode(br#"{"parallelism":"Singleton","specs":[],"oops":1}"#)
        .expect_err("deny_unknown_fields");

    assert!(matches!(err, AdmissionError::Invalid(_)));
}

// --- internal-kind fence and the loop's new arms (V30, V34, V35) -----------

mod lake_wave {
    use stair_catalog::{Pipeline, PipelineReservation, Reserve, SpecRelation, TableId};

    use super::*;
    use crate::admission::spec::DropRequest;

    fn org_store_request(pipeline_id: u64, spec_id: u32) -> pb::control::ApplyPipelineRequest {
        let spec = ApplySpec {
            create_type: CreateType::Background,
            if_not_exists: false,
            parallelism: Parallelism::Singleton,
            specs: vec![SpecEntry {
                spec_id,
                body: TaskSpec::OrgStore {
                    org: OrgId::new(ORG),
                },
                parallelism: None,
                input: None,
            }],
        };
        apply_request(pipeline_id, &spec)
    }

    fn materialize_request(pipeline_id: u64) -> pb::control::ApplyPipelineRequest {
        let spec = ApplySpec {
            create_type: CreateType::Background,
            if_not_exists: false,
            parallelism: Parallelism::Singleton,
            specs: vec![SpecEntry {
                spec_id: 9_000,
                body: TaskSpec::Materialize {
                    stream: TopicName::new("lake.orders"),
                    table_id: TableId(uuid::Uuid::from_u128(1)),
                    definition_version: 1,
                    relation: SpecRelation {
                        schema: "stair_lake".to_owned(),
                        table: "t_1".to_owned(),
                    },
                },
                parallelism: None,
                input: None,
            }],
        };
        apply_request(pipeline_id, &spec)
    }

    fn egress_request(pipeline_id: u64) -> pb::control::ApplyPipelineRequest {
        let spec = ApplySpec {
            create_type: CreateType::Background,
            if_not_exists: false,
            parallelism: Parallelism::Singleton,
            specs: vec![SpecEntry {
                spec_id: 9_001,
                body: TaskSpec::Egress {
                    table_id: TableId(uuid::Uuid::from_u128(1)),
                    sink: "warehouse".to_owned(),
                },
                parallelism: None,
                input: None,
            }],
        };
        apply_request(pipeline_id, &spec)
    }

    async fn reserve_run(fx: &Fixture) {
        fx.store
            .apply(
                namespace(),
                None,
                JobSpecMutation::ReservePipelineIds(Reserve::Run(5.try_into().unwrap())),
            )
            .await
            .expect("reserve a run");
    }

    // V30
    #[tokio::test]
    async fn the_public_apply_refuses_internal_specs() {
        let fx = Fixture::new().await;
        for request in [
            org_store_request(7, 700),
            materialize_request(8),
            egress_request(9),
        ] {
            let result = fx.gate.apply_pipeline_public(request, None).await;
            assert_eq!(code(result), Code::InvalidArgument);
        }
    }

    // V13: an egress pipeline's id is its own reservation, so the public drop refuses it too.
    #[tokio::test]
    async fn the_public_drop_refuses_an_egress_pipelines_id() {
        let fx = Fixture::new().await;
        let reserved = fx
            .store
            .apply(
                namespace(),
                None,
                JobSpecMutation::ReservePipelineIds(Reserve::Egress {
                    table: TableId(uuid::Uuid::from_u128(1)),
                    sink: "warehouse".to_owned(),
                }),
            )
            .await
            .expect("reserve")
            .reserved
            .expect("an id");

        let dropped = fx
            .gate
            .drop_pipeline_public(drop_request(u64::from(reserved.get())))
            .await;

        assert_eq!(code(dropped), Code::FailedPrecondition);
    }

    // V30
    #[tokio::test]
    async fn the_public_entries_refuse_an_id_inside_an_org_run_but_not_one_outside() {
        let fx = Fixture::new().await;
        reserve_run(&fx).await;

        let inside = fx
            .gate
            .apply_pipeline_public(request_for(3, CreateType::Background), None)
            .await;
        assert_eq!(code(inside), Code::FailedPrecondition);
        let drop_inside = fx.gate.drop_pipeline_public(drop_request(3)).await;
        assert_eq!(code(drop_inside), Code::FailedPrecondition);

        fx.gate
            .apply_pipeline_public(request_for(40, CreateType::Background), None)
            .await
            .expect("an id outside every run is a public id");
        fx.gate
            .drop_pipeline_public(drop_request(40))
            .await
            .expect("and so is its drop");
    }

    // V30
    #[tokio::test]
    async fn the_loop_refuses_a_public_drop_of_an_org_owned_id_again() {
        let fx = Fixture::new().await;
        reserve_run(&fx).await;
        let request = DropRequest {
            ns: namespace(),
            pipeline_id: PipelineId::new(3),
            expected: None,
        };

        let result = fx.gate.dispatch_drop(&request, true).await;

        assert!(matches!(
            result,
            Err(AdmissionError::Catalog(ApplyError::Reserved { .. }))
        ));
    }

    // V34, U-RW15: a Provision pipeline of only OrgStore reaches Ready with no job.
    #[tokio::test]
    async fn an_org_store_pipeline_reaches_ready_without_a_job() {
        let fx = Fixture::new().await;
        fx.gate
            .apply_pipeline(org_store_request(7, 700), None)
            .await
            .expect("registers");

        let mut phase = None;
        for _ in 0..200 {
            phase = fx
                .store
                .namespace(namespace())
                .await
                .and_then(|doc| doc.pipelines.get(&PipelineId::new(7)).map(|p| p.phase));
            if phase == Some(ProvisionPhase::Ready) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        assert_eq!(phase, Some(ProvisionPhase::Ready));
    }

    // V35 (PD-RW11): a restart re-arms a Failed Materialize pipeline that holds
    // a spec, and only that one.
    #[tokio::test]
    async fn a_restart_retries_a_failed_materialize_pipeline_that_holds_a_spec() {
        let sql = Arc::new(
            SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
                .await
                .expect("mem catalog"),
        );
        let store: Arc<dyn JobSpecStore> = Arc::clone(&sql) as Arc<dyn JobSpecStore>;
        let held = seed_failed_table(&store, 1).await;
        let retired = seed_failed_table(&store, 2).await;
        store
            .apply(
                namespace(),
                None,
                JobSpecMutation::ReplacePipelineSpecs {
                    pipeline_id: retired,
                    specs: Vec::new(),
                },
            )
            .await
            .expect("retire");
        // Replace moves Failed to Provisioning; put the retired one back to Failed.
        store
            .apply(
                namespace(),
                None,
                JobSpecMutation::SetProvisionPhase {
                    pipeline_id: retired,
                    phase: ProvisionPhase::Failed,
                },
            )
            .await
            .expect("fail again");

        let (command_tx, command_rx) = mailbox(8);
        let gate = AdmissionGate::new(Arc::clone(&store), command_tx, 4);
        let (events, worker_events) = WorkerEvents::channel();
        drop(events);
        let root = CancellationToken::new();
        let task = ControllerLoop::new(
            Arc::clone(&store),
            Arc::new(WorkerRegistry::new(Duration::from_secs(15))),
            Box::new(EmptyPlanner),
            command_rx,
            worker_events,
            Duration::from_millis(25),
            gate.handle(),
        )
        .spawn(&root);

        let mut reopened = false;
        for _ in 0..400 {
            let doc = store.namespace(namespace()).await.expect("namespace");
            reopened = doc.pipelines[&held].phase == ProvisionPhase::Provisioning;
            if reopened {
                assert_eq!(
                    doc.pipelines[&retired].phase,
                    ProvisionPhase::Failed,
                    "a retired pipeline is not retried"
                );
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        root.cancel();
        let _ = task.shutdown().await;
        assert!(reopened, "the held pipeline was retried after the restart");
    }

    /// A table pipeline with one Materialize spec, in `Failed`.
    async fn seed_failed_table(store: &Arc<dyn JobSpecStore>, n: u128) -> PipelineId {
        let lr = TableId(uuid::Uuid::from_u128(n));
        let reserved = store
            .apply(
                namespace(),
                None,
                JobSpecMutation::ReservePipelineIds(Reserve::Table(lr)),
            )
            .await
            .expect("reserve")
            .reserved
            .expect("id");
        let spec = stair_catalog::TaskSpecRecord {
            spec_id: SpecId::new(reserved.get() * 100),
            pipeline_id: reserved,
            spec_key: "materialize".to_owned(),
            body: TaskSpec::Materialize {
                stream: TopicName::new(format!("lake.{n}")),
                table_id: lr,
                definition_version: 1,
                relation: SpecRelation {
                    schema: "stair_lake".to_owned(),
                    table: format!("t_{n}"),
                },
            },
            parallelism: None,
            input: Some("{}".to_owned()),
        };
        for mutation in [
            JobSpecMutation::CreatePipeline {
                pipeline: Pipeline {
                    pipeline_id: reserved,
                    org_id: OrgId::new(ORG),
                    kind: PipelineKind::Materialize,
                    phase: ProvisionPhase::Provisioning,
                    parallelism: Parallelism::Singleton,
                },
                specs: vec![spec],
            },
            JobSpecMutation::SetProvisionPhase {
                pipeline_id: reserved,
                phase: ProvisionPhase::Failed,
            },
        ] {
            store
                .apply(namespace(), None, mutation)
                .await
                .expect("seed");
        }
        let _: Option<&PipelineReservation> = None;
        reserved
    }
}
