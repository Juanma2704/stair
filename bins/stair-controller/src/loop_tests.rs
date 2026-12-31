// SPDX-License-Identifier: Apache-2.0
use super::*;
use stair_catalog::{
    AppliedPlanError, CatalogStoreBackend, JobSpecMutation, OrgId, Parallelism, SpecId,
    SqlJobSpecStore, TaskSpec, TaskSpecRecord,
};

use crate::registry::HostAddress;

#[test]
fn minted_terms_are_unique_v4_uuids() {
    let term = mint_term_id();
    let text = term.as_str();

    assert_eq!(text.len(), 36);
    assert_eq!(
        text.split('-').map(str::len).collect::<Vec<_>>(),
        vec![8, 4, 4, 4, 12]
    );
    assert_eq!(&text[14..15], "4", "version nibble");
    assert!(matches!(&text[19..20], "8" | "9" | "a" | "b"), "variant");
    assert_ne!(term, mint_term_id());
}

// Paused time, so this measures the jitter and not the scheduler: with a
// real clock a loaded box can miss a millisecond deadline for reasons that
// have nothing to do with the property under test.
#[tokio::test(start_paused = true)]
async fn the_first_tick_is_jittered_but_lands_within_one_period() {
    let period = Duration::from_secs(10);
    let started = Instant::now();

    jittered_interval(period).tick().await;

    assert!(
        started.elapsed() < period,
        "the herd is spread, not delayed"
    );
}

const PIPELINE: PipelineId = PipelineId::new(7);

fn desired_with(phase: ProvisionPhase) -> DesiredState {
    let pipeline = Pipeline {
        pipeline_id: PIPELINE,
        org_id: stair_catalog::OrgId::new("acme"),
        kind: stair_catalog::PipelineKind::Provision,
        phase,
        parallelism: stair_catalog::Parallelism::Singleton,
    };
    let mut doc = NamespaceDoc::default();
    doc.pipelines.insert(PIPELINE, pipeline);
    DesiredState::default().with_namespace(Namespace::Org(stair_catalog::OrgId::new("acme")), doc)
}

/// An `Observed` that has acked one instance of `PIPELINE` on worker 1.
fn observed_with_placement() -> Observed {
    let key = ScopeKey::new(WorkerId::new(1), ScopeId::from(PIPELINE));
    let (worker, scope) = key.sched();
    let mut observed = Observed::empty();
    observed.applied.merge_scope(
        worker,
        scope,
        BTreeMap::from([(
            sched::TaskId::new(sched::SpecId::new(70), 0),
            sched::Placement {
                worker_id: worker,
                scope_id: scope,
                partitions: Vec::new(),
            },
        )]),
    );
    observed
}

/// Provision is never frozen (P2.10 D2). `Failed` and unaccepted phases are
/// omitted from render. `Provisioning` and `Ready` are in RenderInput (D3).
#[test]
fn provision_pipelines_are_not_frozen() {
    let cases = [
        (ProvisionPhase::Provisioning, true, false, true),
        (ProvisionPhase::Provisioning, false, false, true),
        (ProvisionPhase::Ready, true, false, true),
        (ProvisionPhase::Failed, true, false, false),
        (ProvisionPhase::Pending, true, false, false),
    ];

    for (phase, placed, expect_frozen, expect_rendered) in cases {
        let observed = if placed {
            observed_with_placement()
        } else {
            Observed::empty()
        };

        let (renderable, frozen) = partition_for_render(&desired_with(phase), &observed);

        let case = format!("{phase:?}, placed={placed}");
        assert_eq!(
            frozen.contains(&ScopeId::from(PIPELINE)),
            expect_frozen,
            "frozen set ({case})"
        );
        assert_eq!(
            renderable
                .namespaces()
                .any(|(_, doc)| doc.pipelines.contains_key(&PIPELINE)),
            expect_rendered,
            "RenderInput ({case})"
        );
    }
}

#[test]
fn an_ack_promotes_the_pushed_set_and_retires_older_pushes() {
    let key = ScopeKey::new(WorkerId::new(1), ScopeId::from(PIPELINE));
    let mut observed = Observed::empty();
    observed
        .pending
        .insert((key, AssignmentVersion::new(1)), BTreeMap::new());
    observed
        .pending
        .insert((key, AssignmentVersion::new(2)), BTreeMap::new());
    observed
        .pending
        .insert((key, AssignmentVersion::new(3)), BTreeMap::new());

    observed.acked(key, AssignmentVersion::new(2));

    assert_eq!(
        observed.pending.keys().copied().collect::<Vec<_>>(),
        vec![(key, AssignmentVersion::new(3))],
        "an ack retires its own push and every older one",
    );
}

#[test]
fn forgetting_a_worker_drops_its_acks_and_its_pushes() {
    let mut observed = observed_with_placement();
    let key = ScopeKey::new(WorkerId::new(1), ScopeId::from(PIPELINE));
    observed
        .pending
        .insert((key, AssignmentVersion::new(1)), BTreeMap::new());

    observed.forget_worker(WorkerId::new(1));

    assert!(observed.placed_scopes().is_empty());
    assert!(observed.pending.is_empty());
}

#[test]
fn unplace_forgets_applied_and_pending_but_keeps_last_plan() {
    let mut observed = observed_with_placement();
    let key = ScopeKey::new(WorkerId::new(1), ScopeId::from(PIPELINE));
    observed
        .pending
        .insert((key, AssignmentVersion::new(1)), BTreeMap::new());
    observed.last_assigned.insert(
        PIPELINE,
        ProvisionConfig::new(
            stair_catalog::ProvisionPlan::new(stair_catalog::OrgId::new("acme"), Vec::new()),
            None,
            1,
        ),
    );

    observed.unplace_scope(ScopeId::from(PIPELINE));

    assert!(observed.placed_scopes().is_empty());
    assert!(observed.pending.is_empty());
    assert!(
        observed.last_assigned.contains_key(&PIPELINE),
        "P16: Recreate still diffs after the slot is gone"
    );

    let (renderable, frozen) =
        partition_for_render(&desired_with(ProvisionPhase::Provisioning), &observed);
    assert!(
        !frozen.contains(&ScopeId::from(PIPELINE)),
        "unplaced Provisioning must not freeze"
    );
    assert!(
        renderable
            .namespaces()
            .any(|(_, doc)| doc.pipelines.contains_key(&PIPELINE)),
        "unplaced Provisioning is first placement again"
    );
}

#[test]
fn placed_sink_stays_in_render_input() {
    let pipeline = Pipeline {
        pipeline_id: PIPELINE,
        org_id: stair_catalog::OrgId::new("acme"),
        kind: PipelineKind::Sink,
        phase: ProvisionPhase::Provisioning,
        parallelism: stair_catalog::Parallelism::Partitioned(
            std::num::NonZeroU32::new(1).expect("nonzero"),
        ),
    };
    let mut doc = NamespaceDoc::default();
    doc.pipelines.insert(PIPELINE, pipeline);
    let desired = DesiredState::default()
        .with_namespace(Namespace::Org(stair_catalog::OrgId::new("acme")), doc);

    let (renderable, frozen) = partition_for_render(&desired, &observed_with_placement());
    assert!(
        !frozen.contains(&ScopeId::from(PIPELINE)),
        "sink must re-render so PlanDiff can emit handoffs"
    );
    assert!(
        renderable
            .namespaces()
            .any(|(_, doc)| doc.pipelines.contains_key(&PIPELINE))
    );
}

async fn test_loop() -> ControllerLoop {
    let sql = Arc::new(
        SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
            .await
            .expect("an in-memory catalog always connects"),
    );
    let store: Arc<dyn JobSpecStore> = Arc::clone(&sql) as Arc<dyn JobSpecStore>;
    let (command_tx, command_rx) = crate::command::mailbox(8);
    let gate = crate::admission::AdmissionGate::new(Arc::clone(&store), command_tx, 1);
    let (_events, worker_events) = crate::registry::WorkerEvents::channel();
    ControllerLoop::new(
        store,
        Arc::new(crate::registry::WorkerRegistry::new(Duration::from_secs(
            15,
        ))),
        Box::new(crate::planner::EmptyPlanner),
        command_rx,
        worker_events,
        Duration::from_millis(25),
        gate.handle(),
    )
}

fn sink_tp() -> sched::TopicPartition {
    sched::TopicPartition::new(
        sched::TopicName::new("acme.orders"),
        sched::PartitionId::new(0),
    )
}

fn place_sink_owner(observed: &mut Observed) {
    let worker = sched::WorkerId::new(1);
    let scope = sched::ScopeId::new(7);
    let task = sched::TaskId::new(sched::SpecId::new(70), 0);
    observed.applied.merge_scope(
        worker,
        scope,
        BTreeMap::from([(
            task,
            sched::Placement {
                worker_id: worker,
                scope_id: scope,
                partitions: vec![sink_tp()],
            },
        )]),
    );
}

#[tokio::test]
async fn holds_dest_until_prev_task_stopped() {
    let mut ctl = test_loop().await;
    let prev = TaskId::new(70, 0);
    let next = TaskId::new(70, 1);
    ctl.transitional.insert(
        sink_tp(),
        HandoffEntry {
            prev_task: prev,
            next_task: next,
            prev_worker: WorkerId::new(1),
            deadline: Instant::now() + HANDOFF_TIMEOUT,
        },
    );
    let dest = ScopePlan {
        desired_set: vec![next],
        ..ScopePlan::default()
    };
    assert!(ctl.holds_dest(&dest));
    ctl.handle_task_stopped(
        WorkerId::new(1),
        pb::worker::TaskStopped {
            task_id: prev.get(),
            scope_id: 7,
        },
    )
    .await;
    assert!(!ctl.holds_dest(&dest));
}

#[tokio::test]
async fn dead_source_releases_handoff_without_waiting() {
    let mut ctl = test_loop().await;
    ctl.transitional.insert(
        sink_tp(),
        HandoffEntry {
            prev_task: TaskId::new(70, 0),
            next_task: TaskId::new(70, 1),
            prev_worker: WorkerId::new(99),
            deadline: Instant::now() + HANDOFF_TIMEOUT,
        },
    );
    ctl.release_due_handoffs();
    assert!(
        ctl.transitional.is_empty(),
        "a missing prev worker is Dead; do not wait 35s"
    );
}

#[tokio::test]
async fn handoff_timeout_releases_the_entry() {
    let mut ctl = test_loop().await;
    tokio::time::pause();
    ctl.transitional.insert(
        sink_tp(),
        HandoffEntry {
            prev_task: TaskId::new(70, 0),
            next_task: TaskId::new(70, 1),
            prev_worker: WorkerId::new(1),
            deadline: Instant::now() + HANDOFF_TIMEOUT,
        },
    );
    tokio::time::advance(HANDOFF_TIMEOUT + Duration::from_millis(1)).await;
    ctl.release_due_handoffs();
    assert!(ctl.transitional.is_empty());
}

fn fence_gate_worker(ctl: &ControllerLoop, version: &str) -> WorkerId {
    let registered = ctl.registry.register(
        HostAddress::new(format!("fence-{version}"), 6700),
        4,
        stair_control::ResourceGroup::new("default"),
        version.to_owned(),
    );
    match registered {
        crate::registry::Registered::Fresh(id) | crate::registry::Registered::Reused(id) => id,
    }
}

fn fence_gate_key(partition: u32) -> sched::TopicPartition {
    sched::TopicPartition::new(
        sched::TopicName::new("acme.orders"),
        sched::PartitionId::new(partition),
    )
}

fn fence_gate_entry(prev_worker: WorkerId, prev_task: u32) -> HandoffEntry {
    HandoffEntry {
        prev_task: TaskId::new(prev_task, 0),
        next_task: TaskId::new(prev_task, 1),
        prev_worker,
        deadline: Instant::now() + HANDOFF_TIMEOUT,
    }
}

#[tokio::test]
async fn fence_gate_empty_list_keeps_the_deadline() {
    let mut ctl = test_loop().await;
    tokio::time::pause();
    let worker = fence_gate_worker(&ctl, "old");
    let key = fence_gate_key(0);
    ctl.transitional
        .insert(key.clone(), fence_gate_entry(worker, 70));
    ctl.release_due_handoffs();
    assert!(
        ctl.transitional.contains_key(&key),
        "an empty gate still waits out HANDOFF_TIMEOUT"
    );
    tokio::time::advance(HANDOFF_TIMEOUT + Duration::from_millis(1)).await;
    ctl.release_due_handoffs();
    assert!(ctl.transitional.is_empty());
}

#[tokio::test]
async fn fence_gate_unlisted_handoff_holds_past_deadline() {
    let mut ctl = test_loop().await;
    tokio::time::pause();
    ctl.fenced_worker_versions = vec!["new".to_owned()];
    let listed = fence_gate_worker(&ctl, "new");
    let unlisted = fence_gate_worker(&ctl, "old");
    let listed_key = fence_gate_key(0);
    let unlisted_key = fence_gate_key(1);
    ctl.transitional
        .insert(listed_key.clone(), fence_gate_entry(listed, 70));
    ctl.transitional
        .insert(unlisted_key.clone(), fence_gate_entry(unlisted, 71));

    tokio::time::advance(HANDOFF_TIMEOUT + Duration::from_millis(1)).await;
    ctl.release_due_handoffs();
    assert!(!ctl.transitional.contains_key(&listed_key));
    assert!(
        ctl.transitional.contains_key(&unlisted_key),
        "an unlisted previous worker ignores the deadline"
    );

    ctl.handle_task_stopped(
        WorkerId::new(1),
        pb::worker::TaskStopped {
            task_id: TaskId::new(71, 0).get(),
            scope_id: 7,
        },
    )
    .await;
    assert!(
        ctl.transitional.is_empty(),
        "TaskStopped clears the held handoff"
    );

    ctl.transitional
        .insert(unlisted_key, fence_gate_entry(unlisted, 71));
    ctl.registry.remove(unlisted);
    ctl.release_due_handoffs();
    assert!(
        ctl.transitional.is_empty(),
        "the entry leaves when the worker leaves the registry"
    );
}

/// Places nothing, so apply tests are not flooded with probe `AssignTasks`.
struct QuietPlanner;

impl crate::planner::Planner for QuietPlanner {
    fn plan_with_last(
        &self,
        _desired: &DesiredState,
        _workers: &[crate::registry::WorkerRow],
        _last_plans: &BTreeMap<PipelineId, ProvisionConfig>,
    ) -> crate::planner::Plan {
        crate::planner::Plan::default()
    }
}

async fn apply_loop() -> (ControllerLoop, Arc<SqlJobSpecStore>) {
    let sql = Arc::new(
        SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
            .await
            .expect("mem"),
    );
    let store: Arc<dyn JobSpecStore> = Arc::clone(&sql) as _;
    let (command_tx, command_rx) = crate::command::mailbox(8);
    let gate = crate::admission::AdmissionGate::new(Arc::clone(&store), command_tx, 1);
    let (_events, worker_events) = crate::registry::WorkerEvents::channel();
    let ctl = ControllerLoop::new(
        store,
        Arc::new(crate::registry::WorkerRegistry::new(Duration::from_secs(
            15,
        ))),
        Box::new(QuietPlanner),
        command_rx,
        worker_events,
        Duration::from_millis(25),
        gate.handle(),
    );
    (ctl, sql)
}

fn provision_spec(pipeline_id: u32, spec_id: u32) -> TaskSpecRecord {
    TaskSpecRecord {
        spec_id: SpecId::new(spec_id),
        pipeline_id: PipelineId::new(pipeline_id),
        spec_key: format!("spec-{spec_id}"),
        body: TaskSpec::OrgStore {
            org: OrgId::new("acme"),
        },
        parallelism: None,
        input: None,
    }
}

async fn insert_provision(store: &dyn JobSpecStore, pipeline_id: u32, spec_id: u32) {
    insert_provision_specs(
        store,
        pipeline_id,
        vec![provision_spec(pipeline_id, spec_id)],
    )
    .await;
}

/// A `ProvisionConfig` with no steps: the seed only compares what it reads back.
fn applied_config() -> ProvisionConfig {
    ProvisionConfig::new(
        stair_catalog::ProvisionPlan::new(OrgId::new("acme"), Vec::new()),
        None,
        1,
    )
}

async fn insert_provision_specs(
    store: &dyn JobSpecStore,
    pipeline_id: u32,
    specs: Vec<TaskSpecRecord>,
) {
    store
        .apply(
            Namespace::Org(OrgId::new("acme")),
            None,
            JobSpecMutation::CreatePipeline {
                pipeline: Pipeline {
                    pipeline_id: PipelineId::new(pipeline_id),
                    org_id: OrgId::new("acme"),
                    kind: PipelineKind::Provision,
                    phase: ProvisionPhase::Provisioning,
                    parallelism: Parallelism::Singleton,
                },
                specs,
            },
        )
        .await
        .expect("create");
}

async fn catalog_snap(sql: &SqlJobSpecStore) -> std::sync::Arc<DesiredState> {
    JobSpecStore::snapshot(sql).await
}

fn pipeline_phase(desired: &DesiredState, pipeline_id: PipelineId) -> Option<ProvisionPhase> {
    find_pipeline(desired, pipeline_id).map(|(_, pipeline)| pipeline.phase)
}

#[derive(Default)]
struct AppliedCalls {
    /// The phase the catalog held when each `put` ran.
    puts: Vec<Option<ProvisionPhase>>,
    forgotten: Vec<PipelineId>,
}

/// Applied-plan fake. `put` reads the phase the catalog holds when it runs,
/// which is how T8 proves the plan is written before `set_phase` (A3).
struct RecordingApplied {
    catalog: Arc<SqlJobSpecStore>,
    calls: Arc<std::sync::Mutex<AppliedCalls>>,
    put_fails: bool,
}

#[async_trait::async_trait]
impl AppliedPlanStore for RecordingApplied {
    async fn load(&self) -> Result<BTreeMap<PipelineId, ProvisionConfig>, AppliedPlanError> {
        Ok(BTreeMap::new())
    }

    async fn put(
        &self,
        pipeline_id: PipelineId,
        _config: &ProvisionConfig,
    ) -> Result<(), AppliedPlanError> {
        let desired = catalog_snap(&self.catalog).await;
        let phase = pipeline_phase(&desired, pipeline_id);
        self.calls.lock().expect("not poisoned").puts.push(phase);
        if self.put_fails {
            return Err(AppliedPlanError::Decode { column: "config" });
        }
        Ok(())
    }

    async fn forget(&self, pipeline_id: PipelineId) -> Result<(), AppliedPlanError> {
        self.calls
            .lock()
            .expect("not poisoned")
            .forgotten
            .push(pipeline_id);
        Ok(())
    }
}

fn recording_applied(
    ctl: &mut ControllerLoop,
    sql: &Arc<SqlJobSpecStore>,
    put_fails: bool,
) -> Arc<std::sync::Mutex<AppliedCalls>> {
    let calls = Arc::new(std::sync::Mutex::new(AppliedCalls::default()));
    ctl.enable_applied_plans(Arc::new(RecordingApplied {
        catalog: Arc::clone(sql),
        calls: Arc::clone(&calls),
        put_fails,
    }));
    calls
}

/// A5: the drop path deletes the row too, best effort.
#[tokio::test]
async fn dropping_a_pipeline_forgets_its_applied_plan() {
    let (mut ctl, sql) = apply_loop().await;
    let calls = recording_applied(&mut ctl, &sql, false);
    insert_provision(sql.as_ref(), 7, 700).await;

    ctl.delete_pipeline(
        &Namespace::Org(OrgId::new("acme")),
        PipelineId::new(7),
        None,
    )
    .await
    .expect("delete");

    assert_eq!(
        calls.lock().expect("not poisoned").forgotten,
        vec![PipelineId::new(7)],
    );
}

async fn put_applied(sql: &SqlJobSpecStore, pipeline_id: u32, config: &ProvisionConfig) {
    AppliedPlanStore::put(sql, PipelineId::new(pipeline_id), config)
        .await
        .expect("applied plan row");
}

/// T6 (A5): the seed is the durable rows intersected with desired state, so a
/// row whose pipeline is gone is inert without a sweeper.
#[tokio::test]
async fn the_seed_keeps_only_pipelines_the_snapshot_still_holds() {
    let (mut ctl, sql) = apply_loop().await;
    ctl.enable_applied_plans(Arc::clone(&sql) as Arc<dyn AppliedPlanStore>);
    insert_provision(sql.as_ref(), 7, 700).await;
    let config = applied_config();
    put_applied(&sql, 7, &config).await;
    put_applied(&sql, 9, &config).await;

    ctl.seed_last_assigned().await;

    assert_eq!(
        ctl.observed.last_assigned,
        BTreeMap::from([(PipelineId::new(7), config)]),
        "pipeline 9 has no row in desired state, so its plan is never read",
    );
}

/// T7 (A4): recovery clears what acks re-prove and reloads what nothing does.
#[tokio::test]
async fn recovery_clears_placement_and_reseeds_the_applied_plan() {
    let (mut ctl, sql) = apply_loop().await;
    ctl.enable_applied_plans(Arc::clone(&sql) as Arc<dyn AppliedPlanStore>);
    insert_provision(sql.as_ref(), PIPELINE.get(), 700).await;
    let config = applied_config();
    put_applied(&sql, PIPELINE.get(), &config).await;
    ctl.observed = observed_with_placement();

    ctl.recover().await;

    assert!(
        ctl.observed.applied.instances().is_empty(),
        "acked placement is re-acquired, not remembered",
    );
    assert_eq!(
        ctl.observed.last_assigned,
        BTreeMap::from([(PIPELINE, config)]),
    );
}

const SINK_TOPIC: &str = "stream.output.acme";

async fn insert_sink(store: &dyn JobSpecStore) {
    store
        .apply(
            Namespace::Org(OrgId::new("acme")),
            None,
            JobSpecMutation::CreatePipeline {
                pipeline: Pipeline {
                    pipeline_id: PIPELINE,
                    org_id: OrgId::new("acme"),
                    kind: PipelineKind::Sink,
                    phase: ProvisionPhase::Provisioning,
                    parallelism: Parallelism::Singleton,
                },
                specs: vec![TaskSpecRecord {
                    spec_id: SpecId::new(700),
                    pipeline_id: PIPELINE,
                    spec_key: "spec-700".to_owned(),
                    body: TaskSpec::Sink {
                        stream: stair_catalog::TopicName::new(SINK_TOPIC),
                        destination: stair_catalog::SinkRef::new("output"),
                    },
                    parallelism: None,
                    input: None,
                }],
            },
        )
        .await
        .expect("create sink");
}

fn sink_task_id() -> u64 {
    sched::TaskId::new(sched::SpecId::new(700), 0).get()
}

fn scope_failure(hint: pb::worker::RetryHint) -> pb::worker::WorkerControlResponse {
    pb::worker::WorkerControlResponse {
        response: Some(WireResponse::ScopeFailure(pb::worker::ScopeFailure {
            scope_id: PIPELINE.get(),
            task_id: Some(sink_task_id()),
            error: String::new(),
            score: 0,
            object_name: String::new(),
            sqlstate: String::new(),
            redacted_message: String::new(),
            retry_hint: hint as i32,
        })),
    }
}

fn sink_placed(ctl: &ControllerLoop) -> bool {
    ctl.observed
        .applied
        .instances()
        .contains_key(&sched::TaskId::new(sched::SpecId::new(700), 0))
}

fn retry_due(ctl: &ControllerLoop) -> bool {
    ctl.retries
        .get(&PIPELINE)
        .is_some_and(|incident| incident.due.is_some())
}

/// A sink `ScopeFailure` with `RETRYABLE` unplaces the scope, reports `Failed`,
/// and schedules one retry.
#[tokio::test]
async fn sinkstop_retryable_unplaces_and_retries() {
    let (mut ctl, sql) = apply_loop().await;
    insert_sink(sql.as_ref()).await;
    place_sink_owner(&mut ctl.observed);

    ctl.handle_response(
        WorkerId::new(1),
        scope_failure(pb::worker::RetryHint::Retryable),
    )
    .await;

    assert!(!sink_placed(&ctl));
    assert!(retry_due(&ctl));
    assert_eq!(
        pipeline_phase(catalog_snap(&sql).await.as_ref(), PIPELINE),
        Some(ProvisionPhase::Failed)
    );
}

/// A sink `ScopeFailure` with `PERMANENT` unplaces the scope, reports `Failed`,
/// and does not schedule a retry.
#[tokio::test]
async fn sinkstop_permanent_unplaces_without_retry() {
    let (mut ctl, sql) = apply_loop().await;
    insert_sink(sql.as_ref()).await;
    place_sink_owner(&mut ctl.observed);

    ctl.handle_response(
        WorkerId::new(1),
        scope_failure(pb::worker::RetryHint::Permanent),
    )
    .await;

    assert!(!sink_placed(&ctl));
    assert!(!retry_due(&ctl));
    assert_eq!(
        pipeline_phase(catalog_snap(&sql).await.as_ref(), PIPELINE),
        Some(ProvisionPhase::Failed)
    );
}

const LOST_MESSAGE: &str = "log object lost at seq 14871 key p/i/s/9";

/// A `Provisioning` Materialize pipeline on its table's reserved id.
async fn insert_materialize(store: &dyn JobSpecStore) -> PipelineId {
    let table_id = stair_catalog::TableId(uuid::Uuid::from_u128(1));
    let ns = Namespace::Org(OrgId::new("acme"));
    let pipeline_id = store
        .apply(
            ns.clone(),
            None,
            JobSpecMutation::ReservePipelineIds(stair_catalog::Reserve::Table(table_id)),
        )
        .await
        .expect("reserve")
        .reserved
        .expect("id");
    store
        .apply(
            ns,
            None,
            JobSpecMutation::CreatePipeline {
                pipeline: Pipeline {
                    pipeline_id,
                    org_id: OrgId::new("acme"),
                    kind: PipelineKind::Materialize,
                    phase: ProvisionPhase::Provisioning,
                    parallelism: Parallelism::Singleton,
                },
                specs: vec![TaskSpecRecord {
                    spec_id: SpecId::new(pipeline_id.get() * 100),
                    pipeline_id,
                    spec_key: "materialize".to_owned(),
                    body: TaskSpec::Materialize {
                        stream: stair_catalog::TopicName::new("stair.t.lake.1"),
                        table_id,
                        definition_version: 1,
                        relation: stair_catalog::SpecRelation {
                            schema: "stair_lake".to_owned(),
                            table: "t_1".to_owned(),
                        },
                    },
                    parallelism: None,
                    input: None,
                }],
            },
        )
        .await
        .expect("create materialize");
    pipeline_id
}

/// The pipeline's task placed in the pipeline's own scope, as a `ScopeFailure` finds it.
fn place_materialize(observed: &mut Observed, pipeline_id: PipelineId) {
    let worker = sched::WorkerId::new(1);
    let scope = sched::ScopeId::new(pipeline_id.get());
    let task = sched::TaskId::new(sched::SpecId::new(pipeline_id.get() * 100), 0);
    observed.applied.merge_scope(
        worker,
        scope,
        BTreeMap::from([(
            task,
            sched::Placement {
                worker_id: worker,
                scope_id: scope,
                partitions: vec![sink_tp()],
            },
        )]),
    );
}

/// The `ScopeFailure` the worker sends for a lost object (PD9).
fn lost_object_failure(
    pipeline_id: PipelineId,
    hint: pb::worker::RetryHint,
) -> pb::worker::WorkerControlResponse {
    let mut response = scope_failure(hint);
    if let Some(WireResponse::ScopeFailure(failure)) = &mut response.response {
        failure.scope_id = pipeline_id.get();
        failure.error = LOST_MESSAGE.to_owned();
        failure.object_name = "stair.t.lake.1".to_owned();
    }
    response
}

async fn phase_of(sql: &SqlJobSpecStore, pipeline_id: PipelineId) -> Option<ProvisionPhase> {
    pipeline_phase(catalog_snap(sql).await.as_ref(), pipeline_id)
}

fn due(ctl: &ControllerLoop, pipeline_id: PipelineId) -> bool {
    ctl.retries
        .get(&pipeline_id)
        .is_some_and(|incident| incident.due.is_some())
}

/// V12: a lost object fails the pipeline for good: unplaced, `Failed`, no retry.
#[tokio::test]
async fn lost_object_permanent_leaves_failed_without_retry() {
    let (mut ctl, sql) = apply_loop().await;
    let pipeline_id = insert_materialize(sql.as_ref()).await;
    place_materialize(&mut ctl.observed, pipeline_id);
    assert!(!ctl.observed.applied.instances().is_empty());

    ctl.handle_response(
        WorkerId::new(1),
        lost_object_failure(pipeline_id, pb::worker::RetryHint::Permanent),
    )
    .await;

    assert!(ctl.observed.applied.instances().is_empty());
    assert!(!due(&ctl, pipeline_id));
    assert!(ctl.retries.is_empty());
    assert_eq!(
        phase_of(&sql, pipeline_id).await,
        Some(ProvisionPhase::Failed)
    );
}

/// V12 near-miss: the same failure with `Retryable` leaves a due retry.
#[tokio::test]
async fn lost_object_permanent_near_miss_retryable_leaves_due_retry() {
    let (mut ctl, sql) = apply_loop().await;
    let pipeline_id = insert_materialize(sql.as_ref()).await;
    place_materialize(&mut ctl.observed, pipeline_id);

    ctl.handle_response(
        WorkerId::new(1),
        lost_object_failure(pipeline_id, pb::worker::RetryHint::Retryable),
    )
    .await;

    assert!(due(&ctl, pipeline_id));
}

/// V13: a restart re-arms one retry (PD-RW11); a second lost object ends it again.
#[tokio::test]
async fn lost_object_restart_rearms_once() {
    let (mut ctl, sql) = apply_loop().await;
    let pipeline_id = insert_materialize(sql.as_ref()).await;
    ctl.handle_response(
        WorkerId::new(1),
        lost_object_failure(pipeline_id, pb::worker::RetryHint::Permanent),
    )
    .await;
    assert_eq!(
        phase_of(&sql, pipeline_id).await,
        Some(ProvisionPhase::Failed)
    );
    assert!(ctl.retries.is_empty());

    ctl.rearm_failed_materializers().await;
    assert_eq!(ctl.retries.len(), 1);
    assert!(due(&ctl, pipeline_id));

    ctl.handle_response(
        WorkerId::new(1),
        lost_object_failure(pipeline_id, pb::worker::RetryHint::Permanent),
    )
    .await;
    assert!(ctl.retries.is_empty());
    assert_eq!(
        phase_of(&sql, pipeline_id).await,
        Some(ProvisionPhase::Failed)
    );
}

// ---- P12.41 serving ready ---------------------------------------------------------------

/// The sink's task placed where `sink_placed` looks for it.
fn place_instance(observed: &mut Observed) {
    let (worker, scope) = (sched::WorkerId::new(1), sched::ScopeId::new(PIPELINE.get()));
    observed.applied.merge_scope(
        worker,
        scope,
        BTreeMap::from([(
            sched::TaskId::new(sched::SpecId::new(700), 0),
            sched::Placement {
                worker_id: worker,
                scope_id: scope,
                partitions: Vec::new(),
            },
        )]),
    );
}

fn instance(index: u32) -> TaskId {
    TaskId::new(700, index)
}

fn wire(response: WireResponse) -> pb::worker::WorkerControlResponse {
    pb::worker::WorkerControlResponse {
        response: Some(response),
    }
}

fn progress_of(
    task: TaskId,
    progress: Option<pb::worker::task_progress::Progress>,
) -> pb::worker::WorkerControlResponse {
    wire(WireResponse::Progress(pb::worker::TaskProgress {
        task_id: task.get(),
        scope_id: PIPELINE.get(),
        progress,
    }))
}

fn serving_response(task: TaskId) -> pb::worker::WorkerControlResponse {
    progress_of(
        task,
        Some(pb::worker::task_progress::Progress::Serving(
            pb::worker::Serving {},
        )),
    )
}

fn failure_of(
    task: Option<TaskId>,
    hint: pb::worker::RetryHint,
) -> pb::worker::WorkerControlResponse {
    let mut response = scope_failure(hint);
    if let Some(WireResponse::ScopeFailure(failure)) = &mut response.response {
        failure.task_id = task.map(TaskId::get);
    }
    response
}

fn stopped_response(task: TaskId) -> pb::worker::WorkerControlResponse {
    wire(WireResponse::TaskStopped(pb::worker::TaskStopped {
        task_id: task.get(),
        scope_id: PIPELINE.get(),
    }))
}

async fn serve(ctl: &mut ControllerLoop, worker: u32, index: u32) {
    ctl.handle_response(WorkerId::new(worker), serving_response(instance(index)))
        .await;
}

async fn fail(
    ctl: &mut ControllerLoop,
    worker: u32,
    task: Option<TaskId>,
    hint: pb::worker::RetryHint,
) {
    ctl.handle_response(WorkerId::new(worker), failure_of(task, hint))
        .await;
}

async fn move_to(sql: &SqlJobSpecStore, phase: ProvisionPhase) {
    JobSpecStore::apply(
        sql,
        Namespace::Org(OrgId::new("acme")),
        None,
        JobSpecMutation::SetProvisionPhase {
            pipeline_id: PIPELINE,
            phase,
        },
    )
    .await
    .expect("phase");
}

async fn sink_phase(sql: &SqlJobSpecStore) -> Option<ProvisionPhase> {
    phase_of(sql, PIPELINE).await
}

fn serving_set(ctl: &ControllerLoop) -> Option<Vec<(WorkerId, TaskId)>> {
    ctl.serving
        .get(&PIPELINE)
        .map(|set| set.iter().copied().collect())
}

/// A sink pipeline that has served from two instances on two workers.
async fn two_serving() -> (ControllerLoop, Arc<SqlJobSpecStore>) {
    let (mut ctl, sql) = apply_loop().await;
    insert_sink(sql.as_ref()).await;
    place_instance(&mut ctl.observed);
    serve(&mut ctl, 1, 0).await;
    serve(&mut ctl, 2, 1).await;
    assert_eq!(sink_phase(&sql).await, Some(ProvisionPhase::Ready));
    (ctl, sql)
}

#[tokio::test]
async fn serving_unknown_to_old_schema_changes_no_phase() {
    let (mut ctl, sql) = apply_loop().await;
    insert_sink(sql.as_ref()).await;

    ctl.handle_response(WorkerId::new(1), progress_of(instance(0), None))
        .await;

    assert_eq!(sink_phase(&sql).await, Some(ProvisionPhase::Provisioning));
    assert!(ctl.serving.is_empty());
}

#[tokio::test]
async fn serving_moves_provisioning_to_ready() {
    let (mut ctl, sql) = apply_loop().await;
    insert_sink(sql.as_ref()).await;
    ctl.handle_response(
        WorkerId::new(1),
        wire(WireResponse::AssignmentAck(pb::worker::AssignmentAck {
            assignment_version: 1,
            scope_id: PIPELINE.get(),
            task_ids: vec![instance(0).get()],
        })),
    )
    .await;
    assert_eq!(
        sink_phase(&sql).await,
        Some(ProvisionPhase::Provisioning),
        "an ack never moves a phase"
    );

    serve(&mut ctl, 1, 0).await;

    assert_eq!(sink_phase(&sql).await, Some(ProvisionPhase::Ready));
    assert_eq!(
        serving_set(&ctl),
        Some(vec![(WorkerId::new(1), instance(0))])
    );

    // A scope with no pipeline records nothing.
    let mut stray = serving_response(instance(0));
    if let Some(WireResponse::Progress(progress)) = &mut stray.response {
        progress.scope_id = 99;
    }
    ctl.handle_response(WorkerId::new(1), stray).await;
    assert!(!ctl.serving.contains_key(&PipelineId::new(99)));
}

#[tokio::test]
async fn serving_second_instance_keeps_ready() {
    let (mut ctl, sql) = two_serving().await;

    fail(
        &mut ctl,
        1,
        Some(instance(0)),
        pb::worker::RetryHint::Retryable,
    )
    .await;
    assert_eq!(sink_phase(&sql).await, Some(ProvisionPhase::Ready));
    assert_eq!(
        serving_set(&ctl),
        Some(vec![(WorkerId::new(2), instance(1))])
    );

    fail(
        &mut ctl,
        2,
        Some(instance(1)),
        pb::worker::RetryHint::Retryable,
    )
    .await;
    assert_eq!(sink_phase(&sql).await, Some(ProvisionPhase::Provisioning));
}

#[tokio::test]
async fn serving_task_stopped_empties_set() {
    let (mut ctl, sql) = two_serving().await;

    ctl.handle_response(WorkerId::new(3), stopped_response(instance(0)))
        .await;
    assert_eq!(
        serving_set(&ctl).map(|set| set.len()),
        Some(2),
        "a task the set does not hold changes nothing"
    );

    ctl.handle_response(WorkerId::new(1), stopped_response(instance(0)))
        .await;
    assert_eq!(sink_phase(&sql).await, Some(ProvisionPhase::Ready));
    assert_eq!(serving_set(&ctl).map(|set| set.len()), Some(1));

    ctl.handle_response(WorkerId::new(2), stopped_response(instance(1)))
        .await;
    assert_eq!(sink_phase(&sql).await, Some(ProvisionPhase::Provisioning));
    assert_eq!(serving_set(&ctl), Some(Vec::new()), "reopened, key stays");
    assert!(
        ctl.retries.is_empty(),
        "a stop the controller ordered is not a crash"
    );
}

#[tokio::test]
async fn serving_failure_without_task_id() {
    let (mut ctl, sql) = apply_loop().await;
    insert_sink(sql.as_ref()).await;
    serve(&mut ctl, 1, 0).await;
    serve(&mut ctl, 1, 1).await;
    serve(&mut ctl, 2, 2).await;

    fail(&mut ctl, 1, None, pb::worker::RetryHint::Retryable).await;

    assert_eq!(
        serving_set(&ctl),
        Some(vec![(WorkerId::new(2), instance(2))]),
        "every entry of the failing worker goes, the other worker's stays"
    );
    assert_eq!(sink_phase(&sql).await, Some(ProvisionPhase::Ready));
}

#[tokio::test]
async fn serving_permanent_on_any_instance_fails() {
    let (mut ctl, sql) = two_serving().await;
    fail(
        &mut ctl,
        1,
        Some(instance(0)),
        pb::worker::RetryHint::Retryable,
    )
    .await;
    assert_eq!(
        sink_phase(&sql).await,
        Some(ProvisionPhase::Ready),
        "near miss: a retryable stop of one instance stays ready"
    );

    let (mut ctl, sql) = two_serving().await;
    fail(
        &mut ctl,
        1,
        Some(instance(0)),
        pb::worker::RetryHint::Permanent,
    )
    .await;

    assert_eq!(sink_phase(&sql).await, Some(ProvisionPhase::Failed));
    assert!(!retry_due(&ctl));
    assert!(ctl.retries.is_empty());
    assert!(!ctl.serving.contains_key(&PIPELINE));
    assert!(!sink_placed(&ctl));
}

#[tokio::test]
async fn serving_never_ready_keeps_failed_path() {
    let (mut ctl, sql) = apply_loop().await;
    insert_sink(sql.as_ref()).await;
    place_instance(&mut ctl.observed);

    fail(
        &mut ctl,
        1,
        Some(instance(0)),
        pb::worker::RetryHint::Retryable,
    )
    .await;

    assert_eq!(sink_phase(&sql).await, Some(ProvisionPhase::Failed));
    assert!(retry_due(&ctl));
    assert!(!sink_placed(&ctl));
}

#[tokio::test]
async fn serving_once_ready_retryable_keeps_placement() {
    let (mut ctl, sql) = apply_loop().await;
    insert_sink(sql.as_ref()).await;
    place_instance(&mut ctl.observed);
    ctl.retries.insert(
        PIPELINE,
        RetryIncident {
            delays: Box::new(std::iter::once(Duration::from_millis(200))),
            due: None,
        },
    );
    serve(&mut ctl, 1, 0).await;

    fail(
        &mut ctl,
        1,
        Some(instance(0)),
        pb::worker::RetryHint::Retryable,
    )
    .await;

    assert_eq!(sink_phase(&sql).await, Some(ProvisionPhase::Provisioning));
    assert!(retry_due(&ctl));
    assert!(
        sink_placed(&ctl),
        "the placement stays until the retry is due"
    );

    ctl.reconcile_pass().await;
    assert!(
        sink_placed(&ctl),
        "a pass before the due time pushes nothing new"
    );

    tokio::time::sleep(Duration::from_millis(250)).await;
    ctl.reconcile_pass().await;
    assert!(
        !sink_placed(&ctl),
        "due: unplaced, so the next pass re-pushes"
    );
    assert!(!retry_due(&ctl));
    assert!(
        ctl.retries.contains_key(&PIPELINE),
        "the incident outlives the retry"
    );
    assert_eq!(sink_phase(&sql).await, Some(ProvisionPhase::Provisioning));
}

#[tokio::test]
async fn serving_worker_loss_empties_set() {
    #[derive(Clone, Copy)]
    enum Loss {
        Reset,
        Expired,
        Shutdown,
    }
    for loss in [Loss::Reset, Loss::Expired, Loss::Shutdown] {
        let lose = async |ctl: &mut ControllerLoop, worker: u32| {
            let worker = WorkerId::new(worker);
            match loss {
                Loss::Reset => {
                    ctl.handle_stream_event(StreamEvent::Connected(worker))
                        .await
                }
                Loss::Expired => ctl.handle_worker_event(WorkerEvent::Expired(worker)).await,
                Loss::Shutdown => {
                    ctl.handle_response(
                        worker,
                        wire(WireResponse::Shutdown(pb::worker::Shutdown {})),
                    )
                    .await;
                }
            }
        };

        let (mut ctl, sql) = two_serving().await;
        lose(&mut ctl, 1).await;
        assert_eq!(
            serving_set(&ctl),
            Some(vec![(WorkerId::new(2), instance(1))]),
            "another worker's entries stay"
        );
        assert_eq!(sink_phase(&sql).await, Some(ProvisionPhase::Ready));

        lose(&mut ctl, 2).await;
        assert_eq!(sink_phase(&sql).await, Some(ProvisionPhase::Provisioning));
        assert_eq!(serving_set(&ctl), Some(Vec::new()));
        assert!(ctl.retries.is_empty(), "a worker loss schedules no retry");
    }
}

/// Creates a `Ready` pipeline and returns its id. A Materialize pipeline's id is reserved.
async fn insert_with_phase(
    store: &dyn JobSpecStore,
    mut pipeline_id: u32,
    kind: PipelineKind,
    mut specs: Vec<TaskSpecRecord>,
) -> PipelineId {
    if kind == PipelineKind::Materialize {
        let table = stair_catalog::TableId(uuid::Uuid::from_u128(u128::from(pipeline_id)));
        pipeline_id = store
            .apply(
                Namespace::Org(OrgId::new("acme")),
                None,
                JobSpecMutation::ReservePipelineIds(stair_catalog::Reserve::Table(table)),
            )
            .await
            .expect("reserve")
            .reserved
            .expect("id")
            .get();
        for spec in &mut specs {
            spec.pipeline_id = PipelineId::new(pipeline_id);
            spec.spec_id = SpecId::new(pipeline_id * 100);
        }
        if specs.is_empty() {
            specs.push(TaskSpecRecord {
                spec_id: SpecId::new(pipeline_id * 100),
                pipeline_id: PipelineId::new(pipeline_id),
                spec_key: "materialize".to_owned(),
                body: TaskSpec::Materialize {
                    stream: stair_catalog::TopicName::new("stair.t.lake.1"),
                    table_id: table,
                    definition_version: 1,
                    relation: stair_catalog::SpecRelation {
                        schema: "s".to_owned(),
                        table: "t".to_owned(),
                    },
                },
                parallelism: None,
                input: None,
            });
        }
    }
    store
        .apply(
            Namespace::Org(OrgId::new("acme")),
            None,
            JobSpecMutation::CreatePipeline {
                pipeline: Pipeline {
                    pipeline_id: PipelineId::new(pipeline_id),
                    org_id: OrgId::new("acme"),
                    kind,
                    phase: ProvisionPhase::Provisioning,
                    parallelism: Parallelism::Singleton,
                },
                specs,
            },
        )
        .await
        .expect("create");
    store
        .apply(
            Namespace::Org(OrgId::new("acme")),
            None,
            JobSpecMutation::SetProvisionPhase {
                pipeline_id: PipelineId::new(pipeline_id),
                phase: ProvisionPhase::Ready,
            },
        )
        .await
        .expect("ready");
    PipelineId::new(pipeline_id)
}

#[tokio::test]
async fn serving_boot_rule() {
    let (mut ctl, sql) = apply_loop().await;
    let store = sql.as_ref();
    let operational = TaskSpecRecord {
        spec_id: SpecId::new(5000),
        pipeline_id: PipelineId::new(50),
        spec_key: "operational".to_owned(),
        body: TaskSpec::Operational {
            table_id: stair_catalog::TableId(uuid::Uuid::from_u128(50)),
            definition_version: 1,
            relation: stair_catalog::SpecRelation {
                schema: "s".to_owned(),
                table: "t".to_owned(),
            },
            mirror: None,
            synced: false,
        },
        parallelism: None,
        input: None,
    };
    let batch = insert_with_phase(store, 9010, PipelineKind::Batch, Vec::new()).await;
    let lake = insert_with_phase(store, 20, PipelineKind::Materialize, Vec::new()).await;
    let sink = insert_with_phase(store, 9030, PipelineKind::Sink, Vec::new()).await;
    let provision = insert_with_phase(
        store,
        9040,
        PipelineKind::Provision,
        vec![provision_spec(9040, 904_000)],
    )
    .await;
    let inert = insert_with_phase(store, 50, PipelineKind::Materialize, vec![operational]).await;

    ctl.recover().await;

    let desired = catalog_snap(&sql).await;
    for id in [batch, lake, sink] {
        assert_eq!(
            pipeline_phase(&desired, id),
            Some(ProvisionPhase::Provisioning),
            "pipeline {id:?} serves, so it reopens"
        );
        assert_eq!(ctl.serving.get(&id), Some(&BTreeSet::new()));
    }
    for id in [provision, inert] {
        assert_eq!(
            pipeline_phase(&desired, id),
            Some(ProvisionPhase::Ready),
            "pipeline {id:?} is inert and stays ready"
        );
        assert!(!ctl.serving.contains_key(&id));
    }
}

#[tokio::test]
async fn serving_ready_stays_rendered() {
    let (mut ctl, sql) = apply_loop().await;
    insert_sink(sql.as_ref()).await;
    place_instance(&mut ctl.observed);
    serve(&mut ctl, 1, 0).await;

    let (renderable, _) = partition_for_render(&*catalog_snap(&sql).await, &ctl.observed);
    assert!(
        renderable
            .namespaces()
            .any(|(_, doc)| doc.pipelines.contains_key(&PIPELINE)),
        "a ready pipeline stays in the plan"
    );
    ctl.reconcile_pass().await;
    assert!(
        sink_placed(&ctl),
        "a pass over a ready pipeline unplaces nothing"
    );

    move_to(&sql, ProvisionPhase::Failed).await;
    let (renderable, _) = partition_for_render(&*catalog_snap(&sql).await, &ctl.observed);
    assert!(
        !renderable
            .namespaces()
            .any(|(_, doc)| doc.pipelines.contains_key(&PIPELINE)),
        "a failed pipeline leaves the plan"
    );
}

#[tokio::test]
async fn serving_completed_still_unplaces() {
    let (mut ctl, sql) = apply_loop().await;
    insert_sink(sql.as_ref()).await;
    place_instance(&mut ctl.observed);

    ctl.handle_response(
        WorkerId::new(1),
        progress_of(
            instance(0),
            Some(pb::worker::task_progress::Progress::Completed(
                pb::worker::Completed {},
            )),
        ),
    )
    .await;
    assert!(!sink_placed(&ctl), "Completed forgets the placement");
    assert_eq!(sink_phase(&sql).await, Some(ProvisionPhase::Ready));

    place_instance(&mut ctl.observed);
    serve(&mut ctl, 1, 0).await;
    assert!(sink_placed(&ctl), "Serving never unplaces");
}

#[tokio::test]
async fn serving_delay_grows_and_survives_ready() {
    let (mut ctl, sql) = apply_loop().await;
    insert_sink(sql.as_ref()).await;
    let delays = [1u64, 2, 4].map(Duration::from_secs);
    ctl.retries.insert(
        PIPELINE,
        RetryIncident {
            delays: Box::new(delays.into_iter()),
            due: None,
        },
    );

    for expected in delays {
        serve(&mut ctl, 1, 0).await;
        assert_eq!(sink_phase(&sql).await, Some(ProvisionPhase::Ready));
        let before = Instant::now();
        fail(
            &mut ctl,
            1,
            Some(instance(0)),
            pb::worker::RetryHint::Retryable,
        )
        .await;
        let due = ctl.retries[&PIPELINE].due.expect("a retry is armed");
        let wait = due - before;
        assert!(
            wait >= expected && wait < expected + Duration::from_millis(500),
            "waited {wait:?}, expected {expected:?}"
        );
    }
}

#[tokio::test]
async fn serving_stream_reset_not_paced() {
    let (mut ctl, _sql) = two_serving().await;

    ctl.handle_stream_event(StreamEvent::Connected(WorkerId::new(1)))
        .await;

    assert!(ctl.retries.is_empty());
}

#[tokio::test]
async fn serving_replace_clears_key() {
    let (mut ctl, sql) = apply_loop().await;
    insert_sink(sql.as_ref()).await;
    place_instance(&mut ctl.observed);
    serve(&mut ctl, 1, 0).await;

    ctl.accept_pipeline(Namespace::Org(OrgId::new("acme")), PIPELINE)
        .await
        .expect("replace");
    assert_eq!(sink_phase(&sql).await, Some(ProvisionPhase::Provisioning));
    assert!(!ctl.serving.contains_key(&PIPELINE));

    place_instance(&mut ctl.observed);
    fail(
        &mut ctl,
        1,
        Some(instance(0)),
        pb::worker::RetryHint::Retryable,
    )
    .await;
    assert_eq!(
        sink_phase(&sql).await,
        Some(ProvisionPhase::Failed),
        "a replaced pipeline takes the never-ready path"
    );
    assert!(retry_due(&ctl));
    assert!(!sink_placed(&ctl));
}

#[tokio::test]
async fn org_set_loop_scope_org_names_the_org_of_an_org_pipeline() {
    let desired = desired_with(ProvisionPhase::Provisioning);

    assert_eq!(
        scope_org(&desired, ScopeId::from(PIPELINE)),
        Some(OrgId::new("acme"))
    );
    assert_eq!(scope_org(&desired, ScopeId::new(99)), None);
}

#[tokio::test]
async fn org_set_loop_adds_the_org_before_the_send_and_drops_it_with_the_worker() {
    let mut ctl = test_loop().await;
    let (writer, reader) = crate::credentials::OrgSetWriter::channel();
    ctl.enable_org_sets(writer);
    let worker = WorkerId::new(1);
    let key = ScopeKey::new(worker, ScopeId::from(PIPELINE));
    let plan = ScopePlan {
        desired_set: vec![instance(0)],
        ..ScopePlan::default()
    };

    // No stream is connected, so the send itself yields nothing; the org is in the set anyway.
    ctl.push(key, plan, None, Some(OrgId::new("acme"))).await;
    assert!(
        reader
            .borrow()
            .get(&worker)
            .is_some_and(|orgs| orgs.contains(&OrgId::new("acme")))
    );

    ctl.forget_worker(worker);
    assert!(reader.borrow().is_empty());
}

#[tokio::test]
async fn org_set_loop_an_empty_assignment_adds_no_org() {
    let mut ctl = test_loop().await;
    let (writer, reader) = crate::credentials::OrgSetWriter::channel();
    ctl.enable_org_sets(writer);
    let key = ScopeKey::new(WorkerId::new(1), ScopeId::from(PIPELINE));

    ctl.push(key, ScopePlan::default(), None, Some(OrgId::new("acme")))
        .await;

    assert!(reader.borrow().is_empty());
}

/// P13.7 egress E4: the open controller places no `Egress` task, and leaves the pipeline and its
/// phase as stored.
#[tokio::test]
async fn a_parked_egress_pipeline_is_never_placed_and_never_changed() {
    let (mut ctl, sql) = apply_loop().await;
    ctl.planner = Box::new(crate::planner::RenderingPlanner::new());
    let worker = fence_gate_worker(&ctl, "v1");
    let _ = ctl.registry.activate(worker).expect("activate");
    let ns = Namespace::Org(OrgId::new("acme"));
    let table = stair_catalog::TableId(uuid::Uuid::from_u128(1));
    let reserve = stair_catalog::Reserve::Egress {
        table,
        sink: "warehouse".to_owned(),
    };
    let egress = sql
        .apply(
            ns.clone(),
            None,
            JobSpecMutation::ReservePipelineIds(reserve),
        )
        .await
        .expect("reserve")
        .reserved
        .expect("id");
    let spec_id = SpecId::new(egress.get() * 100);
    sql.apply(
        ns,
        None,
        JobSpecMutation::CreatePipeline {
            pipeline: Pipeline {
                pipeline_id: egress,
                org_id: OrgId::new("acme"),
                kind: PipelineKind::Egress,
                phase: ProvisionPhase::Ready,
                parallelism: Parallelism::Singleton,
            },
            specs: vec![TaskSpecRecord {
                spec_id,
                pipeline_id: egress,
                spec_key: "egress".to_owned(),
                body: TaskSpec::Egress {
                    table_id: table,
                    sink: "warehouse".to_owned(),
                },
                parallelism: None,
                input: Some("{}".to_owned()),
            }],
        },
    )
    .await
    .expect("create egress");
    sql.apply(
        Namespace::Org(OrgId::new("acme")),
        None,
        JobSpecMutation::SetPartitionBinding {
            spec_id,
            partitions: crate::cdc::mirror_partitions(),
        },
    )
    .await
    .expect("bind");
    let placed = |ctl: &ControllerLoop| {
        ctl.last_scheduled.as_ref().is_some_and(|plan| {
            plan.instances()
                .keys()
                .any(|task| task.spec_id().get() == spec_id.get())
        })
    };

    ctl.reconcile_pass().await;
    assert!(placed(&ctl), "control: an edition with sinks places it");

    ctl.park_egress();
    ctl.reopen_ready_servers().await;
    ctl.reconcile_pass().await;

    assert!(!placed(&ctl));
    assert_eq!(
        pipeline_phase(catalog_snap(&sql).await.as_ref(), egress),
        Some(ProvisionPhase::Ready)
    );
}
