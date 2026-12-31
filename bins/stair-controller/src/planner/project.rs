// SPDX-License-Identifier: Apache-2.0
//! Catalog rows → `stair-scheduler` input (P-1: the renderer never names a
//! catalog type). The pass keeps the spec bodies aside because `render` returns
//! placements only — [`super::wire`] needs them to build `TaskSpecGroup`s.
//!
//! `PipelineKind::Provision` is skipped (P2.10 D2): those rows are folded by
//! [`crate::apply::plan`], not placed.

use std::collections::BTreeMap;
use std::time::Duration;

use stair_catalog::{
    BatchConfig, DesiredState, LoopCadence, NamespaceDoc, Parallelism, PartitionId, SinkConfig,
    SpecId, TaskSpec, TaskSpecRecord, TopicName,
};
use stair_scheduler as sched;

use crate::registry::WorkerRow;

/// `spec_id` → the catalog material the wire needs after render.
pub(super) type SpecBodies = BTreeMap<u32, SpecBody>;

/// Kafka partitions bound to a spec, as the catalog stores them.
type Bindings = BTreeMap<SpecId, Vec<PartitionId>>;

/// Catalog material needed to build a `TaskSpecGroup` after render.
pub(super) struct SpecBody {
    /// Serialised `TaskSpec` — opaque bytes on the wire.
    pub(super) blob: Vec<u8>,
    /// Serialised `SinkConfig` / `BatchConfig`.
    pub(super) config_blob: Vec<u8>,
    pub(super) org_id: String,
}

/// One pass's render input plus the bodies that survive it.
pub(super) struct Projection {
    pub(super) specs: Vec<sched::SpecShape>,
    pub(super) inventory: sched::Inventory,
    pub(super) bodies: SpecBodies,
}

/// Project the whole snapshot. A row the renderer cannot use is dropped with a
/// warning rather than failing the pass: one bad spec must not stall the fleet.
pub(super) fn project(
    desired: &DesiredState,
    workers: &[WorkerRow],
    sink_consumer: &LoopCadence,
    batch_tick: Duration,
    fenced_versions: &[String],
) -> Projection {
    let mut specs = Vec::new();
    let mut bodies = SpecBodies::new();
    let params = BlobParams {
        sink_consumer,
        batch_tick,
    };

    for (_ns, doc) in desired.namespaces() {
        project_namespace(doc, &mut specs, &mut bodies, &params);
    }

    Projection {
        specs,
        inventory: inventory_of(workers, fenced_versions),
        bodies,
    }
}

struct BlobParams<'a> {
    sink_consumer: &'a LoopCadence,
    batch_tick: Duration,
}

fn project_namespace(
    doc: &NamespaceDoc,
    specs: &mut Vec<sched::SpecShape>,
    bodies: &mut SpecBodies,
    params: &BlobParams<'_>,
) {
    for spec in doc.specs.values() {
        if matches!(
            &spec.body,
            TaskSpec::OrgStore { .. } | TaskSpec::Operational { .. }
        ) {
            continue;
        }
        project_single_spec(spec, doc, specs, bodies, params);
    }
}

fn project_single_spec(
    spec: &TaskSpecRecord,
    doc: &NamespaceDoc,
    specs: &mut Vec<sched::SpecShape>,
    bodies: &mut SpecBodies,
    params: &BlobParams<'_>,
) {
    let Some(pipeline) = doc.pipelines.get(&spec.pipeline_id) else {
        tracing::warn!(
            spec_id = spec.spec_id.get(),
            pipeline_id = spec.pipeline_id.get(),
            "spec has no pipeline; skipped"
        );
        return;
    };

    let spec_id = spec.spec_id.get();
    if bodies.contains_key(&spec_id) {
        tracing::warn!(
            spec_id,
            "duplicate spec_id across namespaces; keeping first"
        );
        return;
    }

    let config_blob = match &spec.body {
        TaskSpec::Sink { stream, .. } => {
            let Some(bytes) = sink_config_blob(spec, pipeline, stream, params.sink_consumer) else {
                return;
            };
            bytes
        }
        TaskSpec::Batch => {
            let Some(bytes) = batch_config_blob(spec, pipeline, params.batch_tick) else {
                return;
            };
            bytes
        }
        TaskSpec::Materialize { .. } | TaskSpec::Cdc { .. } | TaskSpec::Egress { .. } => {
            let Some(bytes) = materialize_config_blob(spec) else {
                return;
            };
            bytes
        }
        TaskSpec::Parse { .. } => {
            let Some(bytes) = config_blob_with_cadence(spec, params.sink_consumer) else {
                return;
            };
            bytes
        }
        TaskSpec::OrgStore { .. } | TaskSpec::Operational { .. } => return,
    };

    let blob = match serde_json::to_vec(&spec.body) {
        Ok(blob) => blob,
        Err(err) => {
            tracing::error!(
                spec_id,
                error = &err as &dyn std::error::Error,
                "task spec is not JSON-serializable; skipped"
            );
            return;
        }
    };

    bodies.insert(
        spec_id,
        SpecBody {
            blob,
            config_blob,
            org_id: pipeline.org_id.as_str().to_owned(),
        },
    );
    specs.push(shape_of(spec, pipeline, &doc.partition_bindings));
}

fn sink_config_blob(
    spec: &TaskSpecRecord,
    pipeline: &stair_catalog::Pipeline,
    stream: &TopicName,
    sink_consumer: &LoopCadence,
) -> Option<Vec<u8>> {
    if !stream.as_str().starts_with("stream.output.") {
        tracing::warn!(
            spec_id = spec.spec_id.get(),
            stream = stream.as_str(),
            "sink spec skipped: unrecognised stream prefix"
        );
        return None;
    }
    let config = SinkConfig::new(
        pipeline.org_id.clone(),
        spec.input.clone().unwrap_or_default(),
        sink_consumer.clone(),
    );
    match serde_json::to_vec(&config) {
        Ok(bytes) => Some(bytes),
        Err(err) => {
            tracing::error!(
                spec_id = spec.spec_id.get(),
                error = &err as &dyn std::error::Error,
                "sink config is not JSON-serializable; skipped"
            );
            None
        }
    }
}

/// The Materialize and Cdc specs' `input` is the worker's whole config (`MaterializeConfig`,
/// with the billed `org` and `subject`, or `CdcConfig`): a Lake table
/// commits on the worker's own policy, so no cadence is added (P12.37 PD3). The worker
/// refuses an unknown field, so a stale blob stops instead of writing Postgres.
fn materialize_config_blob(spec: &TaskSpecRecord) -> Option<Vec<u8>> {
    let blob = spec.input.as_deref().and_then(|input| {
        let config = serde_json::from_str::<serde_json::Value>(input).ok()?;
        config.is_object().then(|| input.as_bytes().to_vec())
    });
    if blob.is_none() {
        tracing::warn!(
            spec_id = spec.spec_id.get(),
            "materialize spec skipped: unreadable input"
        );
    }
    blob
}

/// The spec's `input` is the apply's `ParseConfig` JSON without its
/// cadence; the controller adds the sink cadence here, as for a Sink.
fn config_blob_with_cadence(spec: &TaskSpecRecord, cadence: &LoopCadence) -> Option<Vec<u8>> {
    let blob = spec.input.as_deref().and_then(|input| {
        let mut config = serde_json::from_str::<serde_json::Value>(input).ok()?;
        config
            .as_object_mut()?
            .insert("cadence".to_owned(), serde_json::to_value(cadence).ok()?);
        serde_json::to_vec(&config).ok()
    });
    if blob.is_none() {
        tracing::warn!(
            spec_id = spec.spec_id.get(),
            "materialize or parse spec skipped: unreadable input"
        );
    }
    blob
}

fn batch_config_blob(
    spec: &TaskSpecRecord,
    pipeline: &stair_catalog::Pipeline,
    batch_tick: Duration,
) -> Option<Vec<u8>> {
    let Some(input) = spec.input.as_deref() else {
        tracing::warn!(
            spec_id = spec.spec_id.get(),
            "batch spec skipped: missing process config"
        );
        return None;
    };
    let config = BatchConfig::new(pipeline.org_id.clone(), input, batch_tick);
    match serde_json::to_vec(&config) {
        Ok(bytes) => Some(bytes),
        Err(err) => {
            tracing::error!(
                spec_id = spec.spec_id.get(),
                error = &err as &dyn std::error::Error,
                "batch config is not JSON-serializable; skipped"
            );
            None
        }
    }
}

fn shape_of(
    spec: &TaskSpecRecord,
    pipeline: &stair_catalog::Pipeline,
    bindings: &Bindings,
) -> sched::SpecShape {
    sched::SpecShape {
        spec_id: sched::SpecId::new(spec.spec_id.get()),
        scope_id: sched::ScopeId::new(pipeline.pipeline_id.get()),
        parallelism_policy: policy_of(spec.parallelism.unwrap_or(pipeline.parallelism)),
        max_parallelism: None,
        source: source_of(&spec.body, spec.spec_id, bindings),
    }
}

fn policy_of(parallelism: Parallelism) -> sched::ParallelismPolicy {
    match parallelism {
        Parallelism::Singleton => sched::ParallelismPolicy::Singleton,
        Parallelism::Partitioned(n) => sched::ParallelismPolicy::Partitioned(n),
    }
}

/// A consuming spec with no binding is `awaiting`, which the renderer rejects
/// rather than guessing a partition count (L9).
fn source_of(body: &TaskSpec, spec_id: SpecId, bindings: &Bindings) -> Option<sched::SourceShape> {
    let topic = match body {
        TaskSpec::Sink { stream, .. } => sched::TopicName::new(stream.as_str()),
        TaskSpec::Materialize { stream, .. } | TaskSpec::Parse { stream } => {
            sched::TopicName::new(stream.as_str())
        }
        TaskSpec::OrgStore { .. }
        | TaskSpec::Operational { .. }
        | TaskSpec::Batch
        | TaskSpec::Cdc { .. }
        | TaskSpec::Egress { .. } => return None,
    };
    Some(match bindings.get(&spec_id) {
        None => sched::SourceShape::awaiting(topic),
        Some(parts) => sched::SourceShape::bound(
            topic,
            parts
                .iter()
                .map(|p| sched::PartitionId::new(p.get()))
                .collect(),
        ),
    })
}

pub(super) fn inventory_of(workers: &[WorkerRow], fenced_versions: &[String]) -> sched::Inventory {
    let mut inventory = sched::Inventory::new();
    for row in workers {
        if !fenced_versions.is_empty() && !fenced_versions.contains(&row.version) {
            tracing::warn!(
                worker_id = row.worker_id.get(),
                version = %row.version,
                "worker version is outside fenced_worker_versions; omitted from inventory"
            );
            continue;
        }
        let Some(slots) = sched::WorkerSlots::new(row.slots) else {
            tracing::warn!(
                worker_id = row.worker_id.get(),
                "worker advertised zero slots; omitted from inventory"
            );
            continue;
        };
        inventory.insert(sched::WorkerId::new(row.worker_id.get()), slots);
    }
    inventory
}
