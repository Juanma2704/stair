// SPDX-License-Identifier: Apache-2.0
//! Render seam inside the reconcile loop (`PHASE1_P1.3_CONTROLLER.md` §7.1).
//!
//! One call site per pass; [`Plan`] values are full desired sets (never deltas).
//! P1.4 replaces [`EmptyPlanner`] without moving the seat: production uses
//! [`RenderingPlanner`]. [`is_movable`] pins `Provisioning` pipelines from the
//! pass snapshot; the reconcile loop applies it with the first-placement
//! exception (L11) and never passes AppliedPlan into this planner (L2).
//!
//! The two halves of the conversion live beside this seam: [`project`] turns
//! catalog rows into `stair-scheduler` input, [`wire`] turns the rendered plan
//! into `AssignTasks` payloads.

mod project;
mod wire;

use std::collections::BTreeMap;
use std::time::Duration;

use stair_catalog::{
    DesiredState, LoopCadence, LoopColdStart, Pipeline, PipelineId, ProvisionConfig, ProvisionPhase,
};
use stair_control::{ScopeId, TaskId, WorkerId, pb};
use stair_scheduler as sched;

use crate::registry::WorkerRow;

/// Bootstrap probe scope. Admission rejects pipeline id 0 so this never collides.
pub const PROBE_SCOPE: ScopeId = ScopeId::new(0);

/// One worker's slice of one pipeline scope — the unit the wire assigns, the
/// loop remembers, and `stair_scheduler::diff` reports (A-3).
///
/// The scheduler reimplements these ids rather than depend on `stair-control`,
/// so the orphan rule rules out `From`: [`Self::from_sched`] and [`Self::sched`]
/// are the only two places that translation happens.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct ScopeKey {
    /// Worker the tasks run on. Ordered first, so a map of keys groups by worker.
    pub worker: WorkerId,
    /// Pipeline scope (`ScopeId == PipelineId`).
    pub scope: ScopeId,
}

impl ScopeKey {
    /// A key from wire-side ids.
    #[must_use]
    pub const fn new(worker: WorkerId, scope: ScopeId) -> Self {
        Self { worker, scope }
    }

    /// The same key as the scheduler names it.
    pub(crate) const fn from_sched(worker: sched::WorkerId, scope: sched::ScopeId) -> Self {
        Self::new(WorkerId::new(worker.get()), ScopeId::new(scope.get()))
    }

    /// The scheduler's id pair for this key.
    pub(crate) const fn sched(self) -> (sched::WorkerId, sched::ScopeId) {
        (
            sched::WorkerId::new(self.worker.get()),
            sched::ScopeId::new(self.scope.get()),
        )
    }
}

/// Full desired set for one [`ScopeKey`].
// No `Eq`: generated `TaskSpecGroup` is only `PartialEq`.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct ScopePlan {
    /// Task specs on the wire.
    pub specs: Vec<pb::worker::TaskSpecGroup>,
    /// Ids the worker must ack once started.
    pub task_ids_to_ack: Vec<TaskId>,
    /// Everything this worker should run for the scope.
    pub desired_set: Vec<TaskId>,
}

/// One pass's rendering result.
#[derive(Debug, Default)]
pub struct Plan {
    /// Full desired sets keyed by `(worker, scope)`.
    pub per_scope: BTreeMap<ScopeKey, ScopePlan>,
    /// Placement the reconcile loop feeds to `sched::diff`.
    /// [`EmptyPlanner`] leaves this `None` (probe path; no scheduler plan).
    pub(crate) scheduled: Option<sched::Plan>,
}

/// Renders desired state onto workers (pure; one call site inside the loop).
///
/// `workers` is already `Running && schedulable`. RenderInput membership
/// ([`is_movable`] plus the first-placement exception) is decided by the
/// reconcile loop; this trait renders the snapshot it is given (L2).
pub trait Planner: Send {
    /// Render `desired` onto `workers` with no last-assigned Provision plans.
    fn plan(&self, desired: &DesiredState, workers: &[WorkerRow]) -> Plan {
        self.plan_with_last(desired, workers, &BTreeMap::new())
    }

    /// Render `desired` onto `workers`.
    ///
    /// `last_plans` is the in-memory last-assigned [`ProvisionConfig`] per
    /// pipeline (P16), used only to decide Ensure vs Recreate. The retained
    /// value is the whole config, not [`stair_catalog::ProvisionPlan`]: a
    /// credential or endpoint change lives on `kafka` and is invisible in the
    /// plan. It is not [`sched::AppliedPlan`] — the loop still diffs placement
    /// separately (L2).
    ///
    fn plan_with_last(
        &self,
        desired: &DesiredState,
        workers: &[WorkerRow],
        last_plans: &BTreeMap<PipelineId, ProvisionConfig>,
    ) -> Plan;
}

/// Empty probe assignment per placeable worker. Must not grow placement logic.
#[derive(Debug, Default, Clone, Copy)]
pub struct EmptyPlanner;

impl Planner for EmptyPlanner {
    fn plan_with_last(
        &self,
        _desired: &DesiredState,
        workers: &[WorkerRow],
        _last_plans: &BTreeMap<PipelineId, ProvisionConfig>,
    ) -> Plan {
        Plan {
            per_scope: workers
                .iter()
                .map(|row| {
                    (
                        ScopeKey::new(row.worker_id, PROBE_SCOPE),
                        ScopePlan::default(),
                    )
                })
                .collect(),
            scheduled: None,
        }
    }
}

/// P1.4 production planner: project catalog + inventory, call `sched::render`,
/// convert the result into wire [`ScopePlan`]s.
///
/// Prior-free (L2): this type never sees `sched::AppliedPlan`. The reconcile
/// loop diffs the returned scheduler plan against its acked `AppliedPlan` and
/// decides which [`ScopeKey`]s to push. Partition handoffs are logged there;
/// they have no consumer until the offset ledger.
///
/// Partition counts default to `1` (never `0`). Sink cadence defaults to 5 s / 2_000.
#[derive(Debug, Clone)]
pub struct RenderingPlanner {
    sink_consumer: LoopCadence,
    batch_tick: Duration,
    /// PD5 gate. Empty means every worker version stays in the inventory.
    fenced_worker_versions: Vec<String>,
}

impl Default for RenderingPlanner {
    fn default() -> Self {
        Self::new()
    }
}

impl RenderingPlanner {
    /// Planner with the default Sink cadence.
    pub fn new() -> Self {
        Self {
            sink_consumer: LoopCadence::new(Duration::from_secs(5), 2_000, LoopColdStart::Earliest),
            batch_tick: crate::config::DEFAULT_BATCH_TICK,
            fenced_worker_versions: Vec::new(),
        }
    }

    /// Versions allowed to take tasks. Empty clears the gate.
    #[must_use]
    pub(crate) fn with_fenced_worker_versions(mut self, versions: Vec<String>) -> Self {
        self.fenced_worker_versions = versions;
        self
    }

    /// Detector and ticker period written into every Batch blob.
    #[must_use]
    pub fn with_batch_tick(mut self, tick: Duration) -> Self {
        self.batch_tick = tick;
        self
    }

    /// Cadence written into every Sink blob. Tests inject a non-default value
    /// to prove the encoder copies process config rather than `LoopCadence::default`.
    #[must_use]
    pub fn with_sink_cadence(mut self, consumer: LoopCadence) -> Self {
        self.sink_consumer = consumer;
        self
    }
}

impl Planner for RenderingPlanner {
    fn plan_with_last(
        &self,
        desired: &DesiredState,
        workers: &[WorkerRow],
        _last_plans: &BTreeMap<PipelineId, ProvisionConfig>,
    ) -> Plan {
        let projected = project::project(
            desired,
            workers,
            &self.sink_consumer,
            self.batch_tick,
            &self.fenced_worker_versions,
        );
        let scheduled = sched::render(
            &sched::RenderInput {
                specs: &projected.specs,
            },
            &projected.inventory,
        );
        log_render_diagnostics(&scheduled);

        Plan {
            per_scope: wire::scope_plans(&scheduled, &projected.bodies),
            scheduled: Some(scheduled),
        }
    }
}

/// Whether a pipeline may be placed or moved this pass (`Provisioning` is pinned).
pub fn is_movable(pipeline: &Pipeline) -> bool {
    pipeline.phase != ProvisionPhase::Provisioning
}

/// The renderer returns clamps and rejections as data (P-4); this is where they
/// become operator-visible. Each variant carries its own fields, so one `Debug`
/// field beats a `match` that renames them.
fn log_render_diagnostics(plan: &sched::Plan) {
    for warning in plan.warnings() {
        tracing::warn!(?warning, "scheduler warning");
    }
    for (spec_id, reason) in plan.rejected() {
        tracing::warn!(
            spec_id = spec_id.get(),
            ?reason,
            "scheduler rejected spec; no instances will run",
        );
    }
}

#[cfg(test)]
mod tests;
