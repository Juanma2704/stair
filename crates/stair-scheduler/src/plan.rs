// SPDX-License-Identifier: Apache-2.0
//! Render output: a placement-only plan, clamps as data, and the reverse
//! ownership index the offset ledger queries (A-1, A-5, A-8).

use std::collections::BTreeMap;

use crate::ids::{PartitionId, ScopeId, SpecId, TaskId, TopicName, TopicPartition, WorkerId};

/// Why effective parallelism is below the requested value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ClampReason {
    /// `min(..., P, ...)` bit: partition count is the binding constraint.
    PartitionCount,
    /// `min(..., max_parallelism)` bit.
    MaxParallelism,
}

/// A spec the pass will not place. Other specs in the same pass still render (A-1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RejectReason {
    /// Source declared, binding absent or empty (L9 / K-3). Zero instances.
    AwaitingBinding,
}

/// Clamps and cluster-level facts, returned as data rather than `tracing::warn!`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Warning {
    /// Cluster has no schedulable workers. Plan-level, not per spec (P-4).
    NoWorkers,
    /// Effective parallelism is below the requested value.
    ParallelismClamped {
        /// Spec that was clamped.
        spec_id: SpecId,
        /// Policy request (`1` for Singleton, `n` for Partitioned).
        requested: u32,
        /// After `min(policy, P, max_parallelism)`.
        effective: u32,
        /// Which cap actually bit.
        reason: ClampReason,
    },
    /// Operator (or max-cap) chose `n < P`; several partitions share an instance.
    MorePartitionsThanInstances {
        /// Spec whose fan-out is many-to-one.
        spec_id: SpecId,
        /// Discovered partition count.
        partitions: u32,
        /// Effective instance count.
        instances: u32,
    },
    /// Topic shrink / recreate: partition ids vanished on a topic that is still
    /// placed. Emitted by [`crate::diff`], never by [`crate::render`] — render
    /// is prior-free (L2) and cannot see the applied plan (K-4 / L9).
    PartitionsDisappeared {
        /// Topic that is still present in `next`.
        topic: TopicName,
        /// Partition ids that were in `prev` and are missing in `next`.
        partitions: Vec<PartitionId>,
    },
}

/// One derived instance: where it runs and which partitions it owns.
///
/// `scope_id` is stored so [`crate::diff`] can key by `(WorkerId, ScopeId)`
/// without retaining the input slice (A-3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Placement {
    /// Worker this instance is assigned to (stage 1).
    pub worker_id: WorkerId,
    /// Pipeline scope this instance belongs to (L7).
    pub scope_id: ScopeId,
    /// Sorted `(topic, partition)` pairs. Empty for non-consuming specs.
    pub partitions: Vec<TopicPartition>,
}

/// Infallible output of [`crate::render`]. A rejected spec is a map entry, not
/// a failed pass (A-1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Plan {
    instances: BTreeMap<TaskId, Placement>,
    warnings: Vec<Warning>,
    rejected: BTreeMap<SpecId, RejectReason>,
    inputs_digest: u64,
    /// Reverse index: `(topic, partition) → (task, worker)`. Built once;
    /// [`Self::owner_of`] is the ledger's 5s-per-instance hot path (A-5).
    owners: BTreeMap<TopicPartition, (TaskId, WorkerId)>,
}

impl Plan {
    pub(crate) fn from_parts(
        instances: BTreeMap<TaskId, Placement>,
        warnings: Vec<Warning>,
        rejected: BTreeMap<SpecId, RejectReason>,
        inputs_digest: u64,
    ) -> Self {
        let owners = build_owners(&instances);
        Self {
            instances,
            warnings,
            rejected,
            inputs_digest,
            owners,
        }
    }

    /// Derived instances keyed by packed [`TaskId`].
    pub fn instances(&self) -> &BTreeMap<TaskId, Placement> {
        &self.instances
    }

    /// Clamps and cluster-level facts.
    pub fn warnings(&self) -> &[Warning] {
        &self.warnings
    }

    /// Specs that produced zero instances, with why.
    pub fn rejected(&self) -> &BTreeMap<SpecId, RejectReason> {
        &self.rejected
    }

    /// Hash of the canonicalised `(RenderInput, Inventory)` this plan came from (A-8).
    ///
    /// Unchanged digest ⇒ the controller skips `render` entirely (L8 / K-9).
    pub fn inputs_digest(&self) -> u64 {
        self.inputs_digest
    }

    /// Who owns this partition in this plan. `None` if the partition is not placed.
    pub fn owner_of(&self, tp: &TopicPartition) -> Option<(TaskId, WorkerId)> {
        self.owners.get(tp).copied()
    }

    /// The full reverse index. Prefer [`Self::owner_of`] at call sites.
    pub fn owners(&self) -> &BTreeMap<TopicPartition, (TaskId, WorkerId)> {
        &self.owners
    }

    /// Mark this plan as the acked assignment. Only the controller should call
    /// this, after workers have acked — a rendered-but-unpushed plan is not
    /// observed state (A-2).
    #[must_use]
    pub fn into_applied(self) -> AppliedPlan {
        AppliedPlan { plan: self }
    }
}

/// Observed placement, obtainable only from an acked [`Plan`] (A-2).
///
/// `diff` takes this on the `prev` side so a plan the controller computed but
/// failed to push cannot be mistaken for live state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppliedPlan {
    plan: Plan,
}

impl AppliedPlan {
    /// Empty observed state: first pass after a controller restart, or no
    /// acked assignment yet. Safe because a new control stream tears the
    /// worker down before `InitAck`.
    #[must_use]
    pub fn empty() -> Self {
        Self {
            plan: Plan::from_parts(BTreeMap::new(), Vec::new(), BTreeMap::new(), 0),
        }
    }

    /// Underlying instances.
    pub fn instances(&self) -> &BTreeMap<TaskId, Placement> {
        self.plan.instances()
    }

    /// Reverse ownership index of the acked plan.
    pub fn owners(&self) -> &BTreeMap<TopicPartition, (TaskId, WorkerId)> {
        self.plan.owners()
    }

    /// [`Plan::owner_of`] against the acked plan.
    pub fn owner_of(&self, tp: &TopicPartition) -> Option<(TaskId, WorkerId)> {
        self.plan.owner_of(tp)
    }

    /// Replace the observed placement for one `(worker, scope)` pair.
    ///
    /// An empty `instances` map is an acked stop: that pair is no longer
    /// running. Call only after an `AssignmentAck` (A-2).
    pub fn merge_scope(
        &mut self,
        worker_id: WorkerId,
        scope_id: ScopeId,
        instances: BTreeMap<TaskId, Placement>,
    ) {
        self.plan.instances.retain(|_, placement| {
            !(placement.worker_id == worker_id && placement.scope_id == scope_id)
        });
        self.plan
            .instances
            .extend(instances.into_iter().filter(|(_, placement)| {
                placement.worker_id == worker_id && placement.scope_id == scope_id
            }));
        self.plan.owners = build_owners(&self.plan.instances);
    }

    /// Drop every instance on `worker_id`.
    ///
    /// A new control stream resets the worker (P1.1 rule 2); observed state
    /// for that worker is empty until the next ack.
    pub fn forget_worker(&mut self, worker_id: WorkerId) {
        self.plan
            .instances
            .retain(|_, placement| placement.worker_id != worker_id);
        self.plan.owners = build_owners(&self.plan.instances);
    }
}

pub(crate) fn build_owners(
    instances: &BTreeMap<TaskId, Placement>,
) -> BTreeMap<TopicPartition, (TaskId, WorkerId)> {
    let mut owners = BTreeMap::new();
    for (task_id, placement) in instances {
        for tp in &placement.partitions {
            owners.insert(tp.clone(), (*task_id, placement.worker_id));
        }
    }
    owners
}

/// Full desired set for one `(worker, scope)` pair (A-3). Empty means stop
/// every task in that scope on that worker (`desired_set` stop semantics).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopeAssignment {
    /// `TaskId → sorted partitions` that should run. Level-based, not a delta.
    pub desired_set: BTreeMap<TaskId, Vec<TopicPartition>>,
}

/// Cross-worker partition ownership change (A-4 / L6). Same-worker partition
/// reshuffles are *not* handoffs — they are a local stop-then-start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionHandoff {
    /// Partition whose owner moved across workers.
    pub tp: TopicPartition,
    /// Outgoing `(task, worker)`.
    pub from: (TaskId, WorkerId),
    /// Incoming `(task, worker)`.
    pub to: (TaskId, WorkerId),
}

/// Structural diff of an acked plan against a newly rendered one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanDiff {
    per_scope: BTreeMap<(WorkerId, ScopeId), ScopeAssignment>,
    handoffs: Vec<PartitionHandoff>,
    /// Partitions that existed in `prev` on a topic still present in `next`,
    /// but are gone from `next` (K-4 / L9). Computed by [`crate::diff`] because
    /// [`crate::render`] is prior-free (L2) and cannot see the applied plan.
    disappeared: Vec<TopicPartition>,
}

impl PlanDiff {
    pub(crate) fn new(
        per_scope: BTreeMap<(WorkerId, ScopeId), ScopeAssignment>,
        mut handoffs: Vec<PartitionHandoff>,
        mut disappeared: Vec<TopicPartition>,
    ) -> Self {
        handoffs.sort_by(|a, b| a.tp.cmp(&b.tp));
        disappeared.sort();
        Self {
            per_scope,
            handoffs,
            disappeared,
        }
    }

    /// `(worker, scope)` pairs whose desired set changed. Omitted pairs are
    /// unchanged; an included empty set means "stop everything in this scope
    /// on this worker".
    pub fn per_scope(&self) -> &BTreeMap<(WorkerId, ScopeId), ScopeAssignment> {
        &self.per_scope
    }

    /// Cross-worker partition moves. Seeds the controller's transitional
    /// owner set (L6).
    pub fn handoffs(&self) -> &[PartitionHandoff] {
        &self.handoffs
    }

    /// Topic shrink / recreate: partition ids dropped on a still-present topic.
    pub fn disappeared(&self) -> &[TopicPartition] {
        &self.disappeared
    }

    /// K-4 as [`Warning::PartitionsDisappeared`], grouped by topic.
    pub fn warnings(&self) -> Vec<Warning> {
        let mut by_topic: BTreeMap<TopicName, Vec<PartitionId>> = BTreeMap::new();
        for tp in &self.disappeared {
            by_topic
                .entry(tp.topic.clone())
                .or_default()
                .push(tp.partition);
        }
        by_topic
            .into_iter()
            .map(|(topic, mut partitions)| {
                partitions.sort_unstable();
                Warning::PartitionsDisappeared { topic, partitions }
            })
            .collect()
    }

    /// No assignment work, no handoffs, no vanished partitions. Derived (A-9).
    pub fn is_noop(&self) -> bool {
        self.per_scope.is_empty() && self.handoffs.is_empty() && self.disappeared.is_empty()
    }
}

/// Parallelism decision for one spec, without placing the cluster (A-6).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParallelismExplanation {
    /// Spec being explained.
    pub spec_id: SpecId,
    /// Policy request (`1` for Singleton).
    pub requested: u32,
    /// After clamp, or `0` when rejected / no workers.
    pub effective: u32,
    /// `Some` iff the spec declared a source and a non-empty binding.
    pub partition_count: Option<u32>,
    /// Present when `effective < requested` and the spec was not rejected.
    pub clamp: Option<ClampReason>,
    /// Present when the spec places zero instances for a spec-local reason.
    pub reject: Option<RejectReason>,
    /// Inventory was empty. Cluster-level; not a per-spec reject (P-4).
    pub no_workers: bool,
}

/// Shared by [`crate::render`] and [`crate::explain_parallelism`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResolvedSpec {
    Rejected(RejectReason),
    Place {
        requested: u32,
        effective: u32,
        partition_count: Option<u32>,
        clamp: Option<ClampReason>,
    },
}

pub(crate) fn requested_parallelism(policy: crate::input::ParallelismPolicy) -> u32 {
    match policy {
        crate::input::ParallelismPolicy::Singleton => 1,
        crate::input::ParallelismPolicy::Partitioned(n) => n.get(),
    }
}

pub(crate) fn resolve_spec(spec: &crate::input::SpecShape) -> ResolvedSpec {
    if let Some(source) = &spec.source
        && source.is_awaiting()
    {
        return ResolvedSpec::Rejected(RejectReason::AwaitingBinding);
    }

    let requested = requested_parallelism(spec.parallelism_policy);
    let partition_count = spec.source.as_ref().and_then(|s| {
        s.partitions
            .as_ref()
            .filter(|p| !p.is_empty())
            .map(|p| u32::try_from(p.len()).unwrap_or(u32::MAX))
    });

    let mut effective = requested;
    let mut clamp = None;

    // Partition count first so a tie (P == max) reports PartitionCount.
    if let Some(p) = partition_count
        && p < effective
    {
        effective = p;
        clamp = Some(ClampReason::PartitionCount);
    }
    if let Some(max) = spec.max_parallelism
        && max.get() < effective
    {
        effective = max.get();
        clamp = Some(ClampReason::MaxParallelism);
    }

    ResolvedSpec::Place {
        requested,
        effective,
        partition_count,
        clamp,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::WorkerSlots;
    use crate::diff::diff;
    use crate::ids::TaskId;
    use crate::input::{Inventory, ParallelismPolicy, RenderInput, SpecShape};
    use crate::render::render;

    fn slots(n: u32) -> WorkerSlots {
        WorkerSlots::new(n).expect("slots")
    }

    fn provision(spec: u32, scope: u32) -> SpecShape {
        SpecShape {
            spec_id: SpecId::new(spec),
            scope_id: ScopeId::new(scope),
            parallelism_policy: ParallelismPolicy::Singleton,
            max_parallelism: None,
            source: None,
        }
    }

    #[test]
    fn merge_scope_then_identical_render_is_noop() {
        let spec = provision(1, 7);
        let inv: Inventory = [(WorkerId::new(1), slots(2))].into_iter().collect();
        let next = render(&RenderInput { specs: &[spec] }, &inv);

        let mut applied = AppliedPlan::empty();
        let mut by_scope: BTreeMap<(WorkerId, ScopeId), BTreeMap<TaskId, Placement>> =
            BTreeMap::new();
        for (task_id, placement) in next.instances() {
            by_scope
                .entry((placement.worker_id, placement.scope_id))
                .or_default()
                .insert(*task_id, placement.clone());
        }
        for ((worker, scope), instances) in by_scope {
            applied.merge_scope(worker, scope, instances);
        }

        assert_eq!(applied.instances(), next.instances());
        assert!(diff(&applied, &next).is_noop());
    }

    #[test]
    fn empty_merge_removes_the_scope() {
        let spec = provision(1, 7);
        let inv: Inventory = [(WorkerId::new(1), slots(2))].into_iter().collect();
        let next = render(&RenderInput { specs: &[spec] }, &inv);
        let mut applied = next.clone().into_applied();

        applied.merge_scope(WorkerId::new(1), ScopeId::new(7), BTreeMap::new());
        assert!(applied.instances().is_empty());

        let empty = render(&RenderInput { specs: &[] }, &inv);
        assert!(diff(&applied, &empty).is_noop());
    }

    #[test]
    fn forget_worker_drops_only_that_worker() {
        let spec = provision(1, 7);
        let inv: Inventory = [(WorkerId::new(1), slots(2)), (WorkerId::new(2), slots(2))]
            .into_iter()
            .collect();
        let next = render(&RenderInput { specs: &[spec] }, &inv);
        let mut applied = next.clone().into_applied();
        let owner = next.instances().values().next().expect("placed").worker_id;

        applied.forget_worker(owner);
        assert!(
            applied
                .instances()
                .values()
                .all(|placement| placement.worker_id != owner)
        );
    }

    #[test]
    fn vanished_scope_diffs_to_an_empty_desired_set() {
        let spec = provision(1, 7);
        let inv: Inventory = [(WorkerId::new(1), slots(2))].into_iter().collect();
        let placed = render(&RenderInput { specs: &[spec] }, &inv);
        let applied = placed.clone().into_applied();
        let gone = render(&RenderInput { specs: &[] }, &inv);

        let delta = diff(&applied, &gone);
        assert_eq!(delta.per_scope().len(), 1);
        let assignment = delta
            .per_scope()
            .get(&(WorkerId::new(1), ScopeId::new(7)))
            .expect("vanished scope is in the diff");
        assert!(
            assignment.desired_set.is_empty(),
            "empty set is the stop signal"
        );
    }
}
