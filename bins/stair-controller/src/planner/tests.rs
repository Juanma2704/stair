// SPDX-License-Identifier: Apache-2.0
use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::time::Duration;

use proptest::prelude::*;
use stair_catalog::{
    BatchConfig, LoopCadence, LoopColdStart, Namespace, NamespaceDoc, OrgId, Parallelism,
    PipelineId, PipelineKind, SinkConfig, SinkRef, SpecId, TaskSpec, TaskSpecRecord, TopicName,
};
use stair_control::TaskId;

use super::*;
use crate::registry::{HostAddress, test_row};

fn row(worker_id: u32) -> WorkerRow {
    test_row(worker_id, HostAddress::new("worker", 6700))
}

fn row_with_slots(worker_id: u32, slots: u32) -> WorkerRow {
    let mut row = row(worker_id);
    row.slots = slots;
    row
}

fn row_with_version(worker_id: u32, version: &str) -> WorkerRow {
    let mut row = row(worker_id);
    row.version = version.to_owned();
    row
}

fn key(worker: u32, scope: u32) -> ScopeKey {
    ScopeKey::new(WorkerId::new(worker), ScopeId::new(scope))
}

fn provision_pipeline(id: u32, phase: ProvisionPhase) -> Pipeline {
    Pipeline {
        pipeline_id: PipelineId::new(id),
        org_id: OrgId::new("acme"),
        kind: PipelineKind::Provision,
        phase,
        parallelism: Parallelism::Singleton,
    }
}

fn provision_spec(spec_id: u32, pipeline_id: u32) -> TaskSpecRecord {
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

fn sink_pipeline(id: u32, phase: ProvisionPhase, n: u32) -> Pipeline {
    Pipeline {
        pipeline_id: PipelineId::new(id),
        org_id: OrgId::new("acme"),
        kind: PipelineKind::Sink,
        phase,
        parallelism: Parallelism::Partitioned(NonZeroU32::new(n).expect("n > 0")),
    }
}

fn sink_spec(spec_id: u32, pipeline_id: u32, topic: &str) -> TaskSpecRecord {
    TaskSpecRecord {
        spec_id: SpecId::new(spec_id),
        pipeline_id: PipelineId::new(pipeline_id),
        spec_key: format!("spec-{spec_id}"),
        body: TaskSpec::Sink {
            stream: TopicName::new(topic),
            destination: SinkRef::new("catalog-sink-ref"),
        },
        parallelism: None,
        input: None,
    }
}

fn batch_pipeline(id: u32, phase: ProvisionPhase, n: u32) -> Pipeline {
    Pipeline {
        pipeline_id: PipelineId::new(id),
        org_id: OrgId::new("acme"),
        kind: PipelineKind::Batch,
        phase,
        parallelism: Parallelism::Partitioned(NonZeroU32::new(n).expect("n > 0")),
    }
}

fn batch_spec(spec_id: u32, pipeline_id: u32) -> TaskSpecRecord {
    TaskSpecRecord {
        spec_id: SpecId::new(spec_id),
        pipeline_id: PipelineId::new(pipeline_id),
        spec_key: format!("spec-{spec_id}"),
        body: TaskSpec::Batch,
        parallelism: None,
        input: Some(r#"{"workflows":[]}"#.to_owned()),
    }
}

fn desired(
    pipeline: Pipeline,
    specs: Vec<TaskSpecRecord>,
    bindings: BTreeMap<SpecId, Vec<stair_catalog::PartitionId>>,
) -> DesiredState {
    let ns = Namespace::Org(pipeline.org_id.clone());
    let mut doc = NamespaceDoc::default();
    doc.pipelines.insert(pipeline.pipeline_id, pipeline);
    for spec in specs {
        doc.specs.insert(spec.spec_id, spec);
    }
    doc.partition_bindings = bindings;
    DesiredState::default().with_namespace(ns, doc)
}

#[test]
fn empty_planner_probes_every_worker_once() {
    let plan = EmptyPlanner.plan(&DesiredState::default(), &[row(1), row(2)]);

    assert_eq!(
        plan.per_scope.keys().copied().collect::<Vec<_>>(),
        vec![
            ScopeKey::new(WorkerId::new(1), PROBE_SCOPE),
            ScopeKey::new(WorkerId::new(2), PROBE_SCOPE),
        ]
    );
    assert!(
        plan.per_scope
            .values()
            .all(|scope| *scope == ScopePlan::default())
    );
}

#[test]
fn no_workers_means_no_probes() {
    assert!(
        EmptyPlanner
            .plan(&DesiredState::default(), &[])
            .per_scope
            .is_empty()
    );
}

#[test]
fn a_provisioning_pipeline_is_pinned() {
    let mut pipeline = provision_pipeline(7, ProvisionPhase::Provisioning);

    assert!(!is_movable(&pipeline));

    pipeline.phase = ProvisionPhase::Ready;
    assert!(is_movable(&pipeline));
}

#[test]
fn a_real_pipeline_never_lands_on_the_probe_scope() {
    // Admission rejects pipeline zero, so the catalog's own conversion can
    // never produce the reserved probe scope (D8).
    assert_ne!(ScopeId::from(PipelineId::new(1)), PROBE_SCOPE);
}

#[test]
fn a_scope_key_round_trips_through_the_scheduler_ids() {
    let original = key(3, 7);
    let (worker, scope) = original.sched();

    assert_eq!(ScopeKey::from_sched(worker, scope), original);
}

#[test]
fn rendering_planner_places_nothing_on_an_empty_catalog() {
    let plan = RenderingPlanner::default().plan(&DesiredState::default(), &[row(1)]);
    assert!(plan.per_scope.is_empty());
}

#[test]
fn provision_spec_produces_no_placement() {
    let snapshot = desired(
        provision_pipeline(7, ProvisionPhase::Provisioning),
        vec![provision_spec(70, 7)],
        BTreeMap::new(),
    );

    let plan = RenderingPlanner::default().plan(&snapshot, &[row(1)]);
    assert!(
        plan.per_scope.is_empty(),
        "Provision rows must not reach the scheduler"
    );
}

/// U-RW21: the dropped-org witness, a `Provision` pipeline with no spec, places
/// nothing.
#[test]
fn a_spec_less_provision_pipeline_produces_no_placement() {
    let snapshot = desired(
        provision_pipeline(7, ProvisionPhase::Provisioning),
        Vec::new(),
        BTreeMap::new(),
    );

    let plan = RenderingPlanner::default().plan(&snapshot, &[row(1)]);

    assert!(plan.per_scope.is_empty(), "the witness is never placed");
}

#[test]
fn unbound_sink_is_rejected_and_places_nothing() {
    let snapshot = desired(
        sink_pipeline(8, ProvisionPhase::Ready, 2),
        vec![sink_spec(40, 8, "stream.output.acme")],
        BTreeMap::new(),
    );

    let plan = RenderingPlanner::default().plan(&snapshot, &[row(1)]);
    assert!(
        plan.per_scope.is_empty(),
        "AwaitingBinding must not invent instances"
    );
}

#[test]
fn bound_sink_blob_derives_serving_only_from_output_prefix() {
    let mut spec = sink_spec(40, 8, "stream.output.acme");
    spec.input = Some(r#"{"serving":[{"id":"warehouse"}]}"#.to_owned());
    let bindings = BTreeMap::from([(spec.spec_id, vec![stair_catalog::PartitionId::new(0)])]);
    let snapshot = desired(
        sink_pipeline(8, ProvisionPhase::Ready, 1),
        vec![spec],
        bindings,
    );

    let plan = RenderingPlanner::new()
        .with_sink_cadence(LoopCadence::new(
            Duration::from_secs(7),
            1_500,
            LoopColdStart::Earliest,
        ))
        .plan(&snapshot, &[row(1)]);
    let instance = &plan.per_scope.get(&key(1, 8)).expect("places").specs[0].instances[0];
    assert!(
        !instance.config_blob.is_empty(),
        "bound sink must carry SinkConfig"
    );
    let config: SinkConfig = serde_json::from_slice(&instance.config_blob).expect("sink blob");
    assert_eq!(config.org, OrgId::new("acme"));
    assert_eq!(config.sink_config, r#"{"serving":[{"id":"warehouse"}]}"#);
    assert_eq!(config.consumer.commit_every, 1_500);
    assert_eq!(config.consumer.commit_interval, Duration::from_secs(7));
    assert!(
        !config.sink_config.contains("catalog-sink-ref"),
        "SinkRef must not be copied into sink_config"
    );
}

#[test]
fn retired_workflow_sink_topic_prefix_is_skipped() {
    let spec = sink_spec(41, 8, "stream.workflow.acme");
    let bindings = BTreeMap::from([(spec.spec_id, vec![stair_catalog::PartitionId::new(0)])]);
    let snapshot = desired(
        sink_pipeline(8, ProvisionPhase::Ready, 1),
        vec![spec],
        bindings,
    );
    let plan = RenderingPlanner::default().plan(&snapshot, &[row(1)]);
    assert!(
        plan.per_scope.is_empty(),
        "retired stream.workflow. prefix must skip the spec"
    );
}

#[test]
fn unrecognised_sink_topic_prefix_is_skipped() {
    let spec = sink_spec(42, 8, "acme.other");
    let bindings = BTreeMap::from([(spec.spec_id, vec![stair_catalog::PartitionId::new(0)])]);
    let snapshot = desired(
        sink_pipeline(8, ProvisionPhase::Ready, 1),
        vec![spec],
        bindings,
    );
    let plan = RenderingPlanner::default().plan(&snapshot, &[row(1)]);
    assert!(
        plan.per_scope.is_empty(),
        "unrecognised sink prefix must skip the spec"
    );
}

#[test]
fn sink_without_kafka_is_still_placed() {
    let spec = sink_spec(43, 8, "stream.output.acme");
    let bindings = BTreeMap::from([(spec.spec_id, vec![stair_catalog::PartitionId::new(0)])]);
    let snapshot = desired(
        sink_pipeline(8, ProvisionPhase::Ready, 1),
        vec![spec],
        bindings,
    );
    let plan = RenderingPlanner::default().plan(&snapshot, &[row(1)]);
    assert!(
        plan.per_scope.contains_key(&key(1, 8)),
        "missing controller kafka must not skip a Sink spec"
    );
}

#[test]
fn a_batch_without_a_source_encodes_a_non_empty_blob_and_takes_no_partition() {
    let spec = batch_spec(50, 9);
    let snapshot = desired(
        batch_pipeline(9, ProvisionPhase::Ready, 1),
        vec![spec],
        BTreeMap::new(),
    );
    let plan = RenderingPlanner::default().plan(&snapshot, &[row(1)]);
    let instance = &plan.per_scope.get(&key(1, 9)).expect("places").specs[0].instances[0];
    assert!(
        !instance.config_blob.is_empty(),
        "bound batch must carry BatchConfig"
    );
    let config: BatchConfig = serde_json::from_slice(&instance.config_blob).expect("batch blob");
    assert_eq!(config.org, OrgId::new("acme"));
    assert_eq!(config.batch_config, r#"{"workflows":[]}"#);
    assert_eq!(config.tick, Duration::from_secs(5));
    assert!(
        instance.partitions.is_empty(),
        "Batch has no source (D-BS17)"
    );
}

#[test]
fn the_batch_tick_is_copied_from_the_planner() {
    let snapshot = desired(
        batch_pipeline(9, ProvisionPhase::Ready, 1),
        vec![batch_spec(50, 9)],
        BTreeMap::new(),
    );
    let plan = RenderingPlanner::default()
        .with_batch_tick(Duration::from_secs(9))
        .plan(&snapshot, &[row(1)]);
    let instance = &plan.per_scope.get(&key(1, 9)).expect("places").specs[0].instances[0];
    let config: BatchConfig = serde_json::from_slice(&instance.config_blob).expect("batch blob");
    assert_eq!(config.tick, Duration::from_secs(9));
}

#[test]
fn batch_without_process_config_is_skipped() {
    let mut spec = batch_spec(51, 9);
    spec.input = None;
    let bindings = BTreeMap::from([(spec.spec_id, vec![stair_catalog::PartitionId::new(0)])]);
    let snapshot = desired(
        batch_pipeline(9, ProvisionPhase::Ready, 1),
        vec![spec],
        bindings,
    );
    let plan = RenderingPlanner::default().plan(&snapshot, &[row(1)]);
    assert!(
        plan.per_scope.is_empty(),
        "missing process config must skip the batch spec"
    );
}

#[test]
fn batch_without_kafka_is_still_placed() {
    let spec = batch_spec(53, 9);
    let bindings = BTreeMap::from([(spec.spec_id, vec![stair_catalog::PartitionId::new(0)])]);
    let snapshot = desired(
        batch_pipeline(9, ProvisionPhase::Ready, 1),
        vec![spec],
        bindings,
    );
    let plan = RenderingPlanner::default().plan(&snapshot, &[row(1)]);
    assert!(
        plan.per_scope.contains_key(&key(1, 9)),
        "missing controller kafka must not skip a Batch spec"
    );
}

#[test]
fn spec_parallelism_overrides_the_pipeline() {
    let mut spec = sink_spec(11, 4, "stream.output.acme");
    spec.parallelism = Some(Parallelism::Partitioned(NonZeroU32::new(2).expect("n > 0")));
    let bindings = BTreeMap::from([(
        spec.spec_id,
        vec![
            stair_catalog::PartitionId::new(0),
            stair_catalog::PartitionId::new(1),
        ],
    )]);
    let snapshot = desired(
        sink_pipeline(4, ProvisionPhase::Ready, 1),
        vec![spec],
        bindings,
    );

    let plan = RenderingPlanner::default().plan(&snapshot, &[row(1)]);
    let scope = plan.per_scope.get(&key(1, 4)).expect("sink places");
    assert_eq!(
        scope.specs[0].instances.len(),
        2,
        "spec.parallelism overrides the pipeline"
    );
}

#[test]
fn zero_slot_workers_are_omitted_from_inventory() {
    let spec = sink_spec(10, 1, "stream.output.acme");
    let bindings = BTreeMap::from([(spec.spec_id, vec![stair_catalog::PartitionId::new(0)])]);
    let snapshot = desired(
        sink_pipeline(1, ProvisionPhase::Ready, 1),
        vec![spec],
        bindings,
    );

    let plan = RenderingPlanner::default().plan(&snapshot, &[row_with_slots(1, 0)]);
    assert!(
        plan.per_scope.is_empty(),
        "a worker with 0 slots cannot enter Inventory"
    );
}

#[test]
fn fence_gate_empty_list_keeps_every_worker() {
    let workers = [row_with_version(1, "old"), row_with_version(2, "new")];
    let inventory = super::project::inventory_of(&workers, &[]);
    assert!(inventory.contains_key(&sched::WorkerId::new(1)));
    assert!(inventory.contains_key(&sched::WorkerId::new(2)));
}

#[test]
fn fence_gate_unlisted_worker_is_omitted() {
    let workers = [row_with_version(1, "old"), row_with_version(2, "new")];
    let listed = vec!["new".to_owned()];
    let inventory = super::project::inventory_of(&workers, &listed);
    assert!(!inventory.contains_key(&sched::WorkerId::new(1)));
    assert!(inventory.contains_key(&sched::WorkerId::new(2)));

    let mut zero = row_with_slots(3, 0);
    zero.version = "new".to_owned();
    let inventory = super::project::inventory_of(std::slice::from_ref(&zero), &listed);
    assert!(
        inventory.is_empty(),
        "a listed worker with zero slots is still omitted"
    );

    let prefix = vec!["ne".to_owned()];
    let inventory = super::project::inventory_of(&workers, &prefix);
    assert!(
        inventory.is_empty(),
        "match is exact string equality, not a prefix"
    );
}

#[test]
fn fence_gate_planner_drops_an_unlisted_worker() {
    let spec = sink_spec(10, 1, "stream.output.acme");
    let bindings = BTreeMap::from([(spec.spec_id, vec![stair_catalog::PartitionId::new(0)])]);
    let snapshot = desired(
        sink_pipeline(1, ProvisionPhase::Ready, 1),
        vec![spec],
        bindings,
    );
    let plan = RenderingPlanner::default()
        .with_fenced_worker_versions(vec!["new".to_owned()])
        .plan(&snapshot, &[row_with_version(1, "old")]);
    assert!(plan.per_scope.is_empty());
}

#[test]
fn projection_does_not_emit_the_probe_scope_for_a_real_pipeline() {
    let spec = sink_spec(70, 7, "stream.output.acme");
    let bindings = BTreeMap::from([(spec.spec_id, vec![stair_catalog::PartitionId::new(0)])]);
    let snapshot = desired(
        sink_pipeline(7, ProvisionPhase::Ready, 1),
        vec![spec],
        bindings,
    );
    let plan = RenderingPlanner::default().plan(&snapshot, &[row(1)]);
    assert!(!plan.per_scope.is_empty());
    assert!(plan.per_scope.keys().all(|key| key.scope != PROBE_SCOPE));
}

fn bound_batch_snapshot() -> DesiredState {
    let spec = batch_spec(50, 9);
    let bindings = BTreeMap::from([(spec.spec_id, vec![stair_catalog::PartitionId::new(0)])]);
    desired(
        batch_pipeline(9, ProvisionPhase::Ready, 1),
        vec![spec],
        bindings,
    )
}

fn batch_blob() -> Option<BatchConfig> {
    let plan = RenderingPlanner::default().plan_with_last(
        &bound_batch_snapshot(),
        &[row(1)],
        &BTreeMap::new(),
    );
    let instance = plan
        .per_scope
        .get(&key(1, 9))?
        .specs
        .first()?
        .instances
        .first()?;
    Some(serde_json::from_slice(&instance.config_blob).expect("batch blob"))
}

#[test]
fn blob_is_placed_with_its_org() {
    let config = batch_blob().expect("placed");
    assert_eq!(config.org.as_str(), "acme");
}

proptest! {
    #[test]
    fn task_id_packing_matches_control_plane(spec_id in any::<u32>(), instance_idx in any::<u32>()) {
        let control = TaskId::new(spec_id, instance_idx);
        let scheduled = sched::TaskId::new(sched::SpecId::new(spec_id), instance_idx);
        prop_assert_eq!(control.get(), scheduled.get());
        prop_assert_eq!(control.spec_id(), scheduled.spec_id().get());
        prop_assert_eq!(control.instance_idx(), scheduled.instance_idx());
    }
}

fn materialize_pipeline(id: u32) -> Pipeline {
    Pipeline {
        pipeline_id: PipelineId::new(id),
        org_id: OrgId::new("acme"),
        kind: PipelineKind::Materialize,
        phase: ProvisionPhase::Ready,
        parallelism: Parallelism::Partitioned(NonZeroU32::MIN),
    }
}

fn materialize_spec(spec_id: u32, pipeline_id: u32, input: &str) -> TaskSpecRecord {
    TaskSpecRecord {
        spec_id: SpecId::new(spec_id),
        pipeline_id: PipelineId::new(pipeline_id),
        spec_key: format!("spec-{spec_id}"),
        body: TaskSpec::Materialize {
            stream: TopicName::new("stair.acme.lake.1"),
            table_id: stair_catalog::TableId(uuid::Uuid::from_u128(1)),
            definition_version: 1,
            relation: stair_catalog::SpecRelation {
                schema: "stair_lake".to_owned(),
                table: "t_1".to_owned(),
            },
        },
        parallelism: None,
        input: Some(input.to_owned()),
    }
}

/// P12.37 PD3: a Materialize blob reaches the worker as the lowering wrote it. The worker
/// refuses an unknown field, so a `cadence` here would stop the task.
#[test]
fn lake_lower_materialize_projection_adds_no_cadence_and_a_sink_keeps_its_own() {
    let input = r#"{"table":{"namespace":"ns","table":"t_1"}}"#;
    let materialize = materialize_spec(50, 9, input);
    let bindings = BTreeMap::from([(
        materialize.spec_id,
        vec![stair_catalog::PartitionId::new(0)],
    )]);
    let snapshot = desired(materialize_pipeline(9), vec![materialize], bindings);
    let cadence = LoopCadence::new(Duration::from_secs(7), 1_500, LoopColdStart::Earliest);

    let plan = RenderingPlanner::new()
        .with_sink_cadence(cadence.clone())
        .plan(&snapshot, &[row(1)]);
    let instance = &plan.per_scope.get(&key(1, 9)).expect("places").specs[0].instances[0];
    let blob: serde_json::Value = serde_json::from_slice(&instance.config_blob).expect("json");
    assert_eq!(
        blob,
        serde_json::from_str::<serde_json::Value>(input).unwrap()
    );
    assert!(blob.get("cadence").is_none());

    // Near miss: a Sink still carries its cadence.
    let mut sink = sink_spec(40, 8, "stream.output.acme");
    sink.input = Some(r#"{"serving":[]}"#.to_owned());
    let bindings = BTreeMap::from([(sink.spec_id, vec![stair_catalog::PartitionId::new(0)])]);
    let snapshot = desired(
        sink_pipeline(8, ProvisionPhase::Ready, 1),
        vec![sink],
        bindings,
    );
    let plan = RenderingPlanner::new()
        .with_sink_cadence(cadence)
        .plan(&snapshot, &[row(1)]);
    let instance = &plan.per_scope.get(&key(1, 8)).expect("places").specs[0].instances[0];
    let config: SinkConfig = serde_json::from_slice(&instance.config_blob).expect("sink blob");
    assert_eq!(config.consumer.commit_every, 1_500);
}
