// SPDX-License-Identifier: Apache-2.0
//! `diff(&AppliedPlan, &Plan) -> PlanDiff` (A-2, A-3, A-4, K-4).

use std::collections::{BTreeMap, BTreeSet};

use crate::ids::{ScopeId, TaskId, TopicName, TopicPartition, WorkerId};
use crate::plan::{AppliedPlan, PartitionHandoff, Placement, Plan, PlanDiff, ScopeAssignment};

/// Compare an acked assignment with a newly rendered plan.
///
/// - `per_scope` is keyed `(WorkerId, ScopeId)` with **full** desired sets,
///   matching the wire's level-based `desired_set` (A-3). Unchanged pairs
///   are omitted; an included empty set means stop that scope on that worker.
/// - `handoffs` lists every cross-worker partition ownership change exactly
///   once (A-4). Same-worker `(TaskId, WorkerId.task)` changes are not
///   handoffs.
/// - `disappeared` is K-4 / L9: partition ids dropped on a topic that still
///   has at least one partition in `next`. Render cannot emit this (L2).
#[must_use]
pub fn diff(prev: &AppliedPlan, next: &Plan) -> PlanDiff {
    let prev_groups = group(prev.instances());
    let next_groups = group(next.instances());

    let mut per_scope: BTreeMap<(WorkerId, ScopeId), ScopeAssignment> = BTreeMap::new();
    let mut keys: Vec<(WorkerId, ScopeId)> = prev_groups.keys().copied().collect();
    for k in next_groups.keys() {
        if !keys.contains(k) {
            keys.push(*k);
        }
    }
    keys.sort();

    for key in keys {
        let prev_set = prev_groups.get(&key);
        let next_set = next_groups.get(&key);
        if prev_set == next_set {
            continue;
        }
        let desired_set = next_set.cloned().unwrap_or_default();
        per_scope.insert(key, ScopeAssignment { desired_set });
    }

    let mut handoffs = Vec::new();
    let prev_owners = prev.owners();
    let next_owners = next.owners();

    for (tp, &from) in prev_owners {
        if let Some(&to) = next_owners.get(tp)
            && from.1 != to.1
        {
            handoffs.push(PartitionHandoff {
                tp: tp.clone(),
                from,
                to,
            });
        }
    }

    let disappeared = disappeared_partitions(prev_owners, next_owners);

    PlanDiff::new(per_scope, handoffs, disappeared)
}

fn group(
    instances: &BTreeMap<TaskId, Placement>,
) -> BTreeMap<(WorkerId, ScopeId), BTreeMap<TaskId, Vec<TopicPartition>>> {
    let mut out: BTreeMap<(WorkerId, ScopeId), BTreeMap<TaskId, Vec<TopicPartition>>> =
        BTreeMap::new();
    for (task_id, placement) in instances {
        out.entry((placement.worker_id, placement.scope_id))
            .or_default()
            .insert(*task_id, placement.partitions.clone());
    }
    out
}

fn disappeared_partitions(
    prev: &BTreeMap<TopicPartition, (TaskId, WorkerId)>,
    next: &BTreeMap<TopicPartition, (TaskId, WorkerId)>,
) -> Vec<TopicPartition> {
    let next_topics: BTreeSet<&TopicName> = next.keys().map(|tp| &tp.topic).collect();
    prev.keys()
        .filter(|tp| next_topics.contains(&tp.topic) && !next.contains_key(*tp))
        .cloned()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::WorkerSlots;
    use crate::ids::{PartitionId, SpecId};
    use crate::input::{Inventory, ParallelismPolicy, RenderInput, SourceShape, SpecShape};
    use crate::render::render;
    use std::num::NonZeroU32;

    fn slots(n: u32) -> WorkerSlots {
        WorkerSlots::new(n).expect("slots")
    }

    #[test]
    fn identical_renders_are_noop() {
        let spec = partitioned(1, 1, 4, "t", 4);
        let inv: Inventory = [(WorkerId::new(1), slots(2)), (WorkerId::new(2), slots(2))]
            .into_iter()
            .collect();
        let input = RenderInput { specs: &[spec] };
        let p = render(&input, &inv);
        let q = render(&input, &inv);
        assert!(diff(&p.clone().into_applied(), &q).is_noop());
    }

    fn partitioned(spec: u32, scope: u32, n: u32, topic: &str, p: u32) -> SpecShape {
        SpecShape {
            spec_id: SpecId::new(spec),
            scope_id: crate::ScopeId::new(scope),
            parallelism_policy: ParallelismPolicy::Partitioned(NonZeroU32::new(n).expect("n")),
            max_parallelism: None,
            source: Some(SourceShape::bound(
                crate::TopicName::new(topic),
                (0..p).map(PartitionId::new).collect(),
            )),
        }
    }
}
