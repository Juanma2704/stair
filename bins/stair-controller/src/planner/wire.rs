// SPDX-License-Identifier: Apache-2.0
//! Rendered placements → `AssignTasks` payloads, one [`ScopePlan`] per
//! [`ScopeKey`]. Level-based by construction: every plan is a full desired set.

use std::collections::BTreeMap;

use stair_control::{TaskId, pb};
use stair_scheduler as sched;

use super::project::{SpecBodies, SpecBody};
use super::{ScopeKey, ScopePlan};

/// Instances of one scope, grouped by the spec that owns them.
type BySpec<'a> = BTreeMap<u32, Vec<(TaskId, &'a sched::Placement)>>;

/// Wire payloads for every `(worker, scope)` the plan places.
pub(super) fn scope_plans(
    scheduled: &sched::Plan,
    bodies: &SpecBodies,
) -> BTreeMap<ScopeKey, ScopePlan> {
    group_by_scope(scheduled)
        .into_iter()
        .map(|(key, by_spec)| (key, scope_plan(by_spec, bodies)))
        .collect()
}

fn group_by_scope(scheduled: &sched::Plan) -> BTreeMap<ScopeKey, BySpec<'_>> {
    let mut grouped: BTreeMap<ScopeKey, BySpec<'_>> = BTreeMap::new();
    for (task_id, placement) in scheduled.instances() {
        grouped
            .entry(ScopeKey::from_sched(
                placement.worker_id,
                placement.scope_id,
            ))
            .or_default()
            .entry(task_id.spec_id().get())
            .or_default()
            .push((TaskId::from_packed(task_id.get()), placement));
    }
    grouped
}

/// `task_ids_to_ack` equals `desired_set` today: every placed task is new to
/// the worker until the offset ledger gives us a reason to distinguish them.
fn scope_plan(by_spec: BySpec<'_>, bodies: &SpecBodies) -> ScopePlan {
    let mut specs = Vec::with_capacity(by_spec.len());
    let mut task_ids = Vec::new();

    for (spec_id, mut instances) in by_spec {
        let Some(body) = bodies.get(&spec_id) else {
            tracing::error!(spec_id, "rendered spec missing from projection; skipped");
            continue;
        };
        instances.sort_by_key(|(task, _)| task.instance_idx());
        task_ids.extend(instances.iter().map(|(task, _)| *task));
        specs.push(spec_group(spec_id, body, &instances));
    }

    task_ids.sort_unstable();
    ScopePlan {
        specs,
        desired_set: task_ids.clone(),
        task_ids_to_ack: task_ids,
    }
}

fn spec_group(
    spec_id: u32,
    body: &SpecBody,
    instances: &[(TaskId, &sched::Placement)],
) -> pb::worker::TaskSpecGroup {
    pb::worker::TaskSpecGroup {
        spec_id: u64::from(spec_id),
        spec_blob: body.blob.clone().into(),
        instances: instances
            .iter()
            .map(|(task, placement)| pb::worker::TaskInstance {
                task_id: task.get(),
                instance_idx: task.instance_idx(),
                partitions: placement
                    .partitions
                    .iter()
                    .map(|tp| tp.partition.get())
                    .collect(),
                org_id: body.org_id.clone(),
                config_blob: body.config_blob.clone().into(),
            })
            .collect(),
    }
}
