// SPDX-License-Identifier: Apache-2.0
//! Domain core: slots, apply (plan → validate → commit), events, emit.
//! Synchronous: the loop is the mutex (`PHASE1_P1.5_WORKER_HOST.md` §6).

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use stair_control::ids::{AssignmentVersion, ScopeId, TaskId, WorkerId};
use stair_control::pb;
use stair_control::session::{ResponseSender, SessionHandler};
use stair_rt::{CancellationToken, StopOutcome};
use tokio::sync::mpsc;
use tokio::task::AbortHandle;

use crate::config::HostConfig;
use crate::slot::{
    Fingerprint, PendingStart, StopFuture, TaskSlot, cancel_timeout_error, stop_future,
    unexpected_exit_error,
};
use crate::task::{
    CompletionPolicy, InstanceDesc, OrgId, PanicPhase, PartitionId, SpecError, StopReason,
    TaskContext, TaskError, TaskEvent, TaskFactory, TaskTelemetry,
};

// ---------------------------------------------------------------------------
// PLAN / VALIDATE / COMMIT (§6)
// ---------------------------------------------------------------------------

/// Typed apply rejection. Becomes an apply-time `ScopeFailure`; nothing is
/// spawned or stopped (M7).
#[derive(Debug, thiserror::Error)]
enum ApplyError {
    #[error("duplicate task id {}", .0.get())]
    DuplicateTaskId(TaskId),
    #[error("contradictory assignment")]
    ContradictoryAssignment,
    #[error("unsatisfiable ack {}", .0.get())]
    UnsatisfiableAck(TaskId),
    #[error("spawn not acked {}", .0.get())]
    SpawnNotAcked(TaskId),
    #[error("cross-scope task id {}", .0.get())]
    CrossScopeTaskId(TaskId),
    #[error("spec id out of range")]
    SpecIdOutOfRange,
    #[error("task id mismatch")]
    TaskIdMismatch,
    #[error("decode failed: {0}")]
    Decode(SpecError),
}

impl ApplyError {
    fn task_id(&self) -> Option<u64> {
        match self {
            ApplyError::DuplicateTaskId(id)
            | ApplyError::UnsatisfiableAck(id)
            | ApplyError::SpawnNotAcked(id)
            | ApplyError::CrossScopeTaskId(id) => Some(id.get()),
            ApplyError::ContradictoryAssignment
            | ApplyError::SpecIdOutOfRange
            | ApplyError::TaskIdMismatch
            | ApplyError::Decode(_) => None,
        }
    }
}

/// One flattened, fingerprinted wire instance — what PLAN needs, named
/// instead of carried as a positional tuple.
struct Candidate {
    id: TaskId,
    fingerprint: Fingerprint,
    spec_blob: bytes::Bytes,
    desc: InstanceDesc,
    partitions: Vec<PartitionId>,
}

/// `desired_set` as a predicate: absent ⇒ additive (§6 p3 only applies when
/// this is explicit).
struct Desired(Option<HashSet<TaskId>>);

impl Desired {
    fn from_wire(set: Option<pb::worker::TaskIdSet>) -> Self {
        Self(set.map(|s| {
            s.task_ids
                .iter()
                .copied()
                .map(TaskId::from_packed)
                .collect()
        }))
    }

    fn contains(&self, id: TaskId) -> bool {
        self.0.as_ref().is_none_or(|set| set.contains(&id))
    }

    fn is_explicit(&self) -> bool {
        self.0.is_some()
    }
}

/// One committed step. `SetPending { pending: None }` is M8's "clear the
/// zombie replacement"; `SetPending { pending: Some(_) }` is a replacement
/// queued behind an in-flight stop.
enum Action {
    Spawn {
        id: TaskId,
        pending: PendingStart,
    },
    Replace {
        id: TaskId,
        pending: PendingStart,
    },
    SetPending {
        id: TaskId,
        pending: Option<PendingStart>,
    },
    Stop(TaskId),
}

impl Action {
    /// The id this action adds to the version's ack `waiting` set —
    /// Spawn/Replace only; SetPending/Stop never gate an ack (M8, S5).
    fn starting_id(&self) -> Option<TaskId> {
        match self {
            Action::Spawn { id, .. } | Action::Replace { id, .. } => Some(*id),
            Action::SetPending { .. } | Action::Stop(_) => None,
        }
    }
}

/// The read-only output of PLAN + VALIDATE. Nothing is mutated to produce
/// this — `HostCore::commit` is the only mutator.
struct Plan {
    scope: ScopeId,
    version: AssignmentVersion,
    ack_ids: Vec<u64>,
    actions: Vec<Action>,
}

impl Plan {
    fn waiting(&self) -> HashSet<TaskId> {
        self.actions
            .iter()
            .filter_map(Action::starting_id)
            .collect()
    }
}

// ---------------------------------------------------------------------------
// State
// ---------------------------------------------------------------------------

struct PendingAck {
    version: AssignmentVersion,
    waiting: HashSet<TaskId>,
    task_ids: Vec<u64>,
}

struct ScopeReset {
    remaining: HashSet<TaskId>,
    root_error: Option<String>,
}

/// The domain core: also the [`SessionHandler`] impl. Never owns `stopping`
/// — that set lives in `TaskHost` and is never handed into the core, even
/// across a reset (`PHASE1_P1.5_WORKER_HOST.md` §5, H1).
pub(crate) struct HostCore<F: TaskFactory> {
    slots: HashMap<TaskId, TaskSlot>,
    pending_ack: HashMap<ScopeId, PendingAck>,
    scope_resets: HashMap<ScopeId, ScopeReset>,
    responses: Option<ResponseSender>,
    factory: F,
    events_tx: mpsc::UnboundedSender<TaskEvent>,
    telemetry_tx: mpsc::Sender<TaskTelemetry>,
    /// S8: stored from Init, diagnostics only.
    #[allow(dead_code)]
    config_epoch: Option<u64>,
    root: CancellationToken,
    cfg: HostConfig,
    /// Stored from Init for diagnostics; not validated in P1.5.
    #[allow(dead_code)]
    worker_id: Option<WorkerId>,
    /// Stop futures produced by a sync mutation, handed to `TaskHost` via
    /// [`take_outbox`](Self::take_outbox) right after the call that made
    /// them (`begin_stop`, teardown). Never polled here.
    outbox_stops: Vec<StopFuture>,
}

impl<F: TaskFactory> HostCore<F> {
    pub(crate) fn new(
        factory: F,
        cfg: HostConfig,
        events_tx: mpsc::UnboundedSender<TaskEvent>,
        telemetry_tx: mpsc::Sender<TaskTelemetry>,
        root: CancellationToken,
    ) -> Self {
        Self {
            slots: HashMap::new(),
            pending_ack: HashMap::new(),
            scope_resets: HashMap::new(),
            responses: None,
            factory,
            events_tx,
            telemetry_tx,
            config_epoch: None,
            root,
            cfg,
            worker_id: None,
            outbox_stops: Vec::new(),
        }
    }

    pub(crate) fn take_outbox(&mut self) -> Vec<StopFuture> {
        std::mem::take(&mut self.outbox_stops)
    }

    /// Attach the sender for a newly Streaming stream (S6).
    pub(crate) fn attach_stream(&mut self, sender: ResponseSender) {
        self.responses = Some(sender);
    }

    /// Drop the current stream's sender; emits become no-ops (S6).
    pub(crate) fn detach_stream(&mut self) {
        self.responses = None;
    }

    /// The current stream's sender, if any (used to await its close on
    /// shutdown).
    pub(crate) fn stream(&self) -> Option<ResponseSender> {
        self.responses.clone()
    }

    #[cfg(test)]
    pub(crate) fn slot_count(&self) -> usize {
        self.slots.len()
    }

    #[cfg(test)]
    pub(crate) fn is_running(&self, id: TaskId) -> bool {
        matches!(self.slots.get(&id), Some(TaskSlot::Running { .. }))
    }

    #[cfg(test)]
    pub(crate) fn is_stopping(&self, id: TaskId) -> bool {
        matches!(self.slots.get(&id), Some(TaskSlot::Stopping { .. }))
    }

    #[cfg(test)]
    pub(crate) fn has_pending_ack(&self, scope: ScopeId) -> bool {
        self.pending_ack.contains_key(&scope)
    }

    #[cfg(test)]
    pub(crate) fn waiting_contains(&self, scope: ScopeId, id: TaskId) -> bool {
        self.pending_ack
            .get(&scope)
            .is_some_and(|p| p.waiting.contains(&id))
    }

    // -- emit --------------------------------------------------------------

    fn emit(&mut self, resp: wire::WireResponse) {
        let Some(sender) = &self.responses else {
            return;
        };
        if sender
            .try_send(pb::worker::WorkerControlResponse {
                response: Some(resp),
            })
            .is_err()
        {
            self.responses = None;
        }
    }

    pub(crate) fn emit_progress(&mut self, t: TaskTelemetry) {
        self.emit(wire::metrics(t));
    }

    pub(crate) fn emit_shutdown(&mut self) {
        self.emit(wire::shutdown());
    }

    fn maybe_ack(&mut self, scope: ScopeId) {
        let Some(pending) = self.pending_ack.get(&scope) else {
            return;
        };
        if !pending.waiting.is_empty() {
            return;
        }
        let version = pending.version.get();
        let task_ids = pending.task_ids.clone();
        self.pending_ack.remove(&scope);
        self.emit(wire::ack(version, scope, task_ids));
    }

    // -- apply (§6) ----------------------------------------------------------

    pub(crate) fn apply_sync(&mut self, assign: pb::worker::AssignTasks) {
        let scope = ScopeId::new(assign.scope_id);
        match self.plan(&assign) {
            Ok(plan) => self.commit(plan),
            Err(err) => {
                tracing::warn!(scope = scope.get(), error = %err, "assignment rejected");
                self.emit(wire::failure(
                    scope,
                    err.task_id(),
                    &TaskError::new(err.to_string()),
                ));
            }
        }
    }

    /// PLAN + VALIDATE. Read-only against `self.slots`; the only side
    /// effect is `self.factory.build()`, which never touches the map.
    fn plan(&self, assign: &pb::worker::AssignTasks) -> Result<Plan, ApplyError> {
        let scope = ScopeId::new(assign.scope_id);
        let candidates = self.flatten(scope, &assign.specs)?; // p1, v6, v1, v5

        let desired = Desired::from_wire(assign.desired_set.clone());
        check_contradictory(&candidates, &desired)?; // v2

        let ack: HashSet<TaskId> = assign
            .task_ids_to_ack
            .iter()
            .copied()
            .map(TaskId::from_packed)
            .collect();
        self.check_ack_satisfiable(scope, &candidates, &ack)?; // v3

        let mut actions = self.actions_for(candidates, &ack, assign.assignment_version)?; // p2, p3, v4
        actions.extend(self.removals(scope, &desired)); // M8

        Ok(Plan {
            scope,
            version: AssignmentVersion::new(assign.assignment_version),
            ack_ids: assign.task_ids_to_ack.clone(),
            actions,
        })
    }

    /// p1 + v6 (spec id / task id shape) + v1 (duplicates) + v5 (cross-scope
    /// ownership) — everything checkable from one instance plus current
    /// state, in one pass.
    fn flatten(
        &self,
        scope: ScopeId,
        specs: &[pb::worker::TaskSpecGroup],
    ) -> Result<Vec<Candidate>, ApplyError> {
        let mut seen = HashSet::new();
        let mut candidates = Vec::new();
        for group in specs {
            let spec_id = u32::try_from(group.spec_id).map_err(|_| ApplyError::SpecIdOutOfRange)?;
            for inst in &group.instances {
                let id = TaskId::new(spec_id, inst.instance_idx);
                if inst.task_id != id.get() {
                    return Err(ApplyError::TaskIdMismatch);
                }
                if !seen.insert(id) {
                    return Err(ApplyError::DuplicateTaskId(id));
                }
                if let Some(existing) = self.slots.get(&id)
                    && existing.scope() != scope
                {
                    return Err(ApplyError::CrossScopeTaskId(id));
                }
                candidates.push(Candidate {
                    id,
                    fingerprint: Fingerprint::compute(
                        &group.spec_blob,
                        &inst.config_blob,
                        &inst.partitions,
                    ),
                    spec_blob: group.spec_blob.clone(),
                    desc: InstanceDesc {
                        task_id: id,
                        instance_idx: inst.instance_idx,
                        org: OrgId::new(inst.org_id.clone()),
                        config_blob: inst.config_blob.clone(),
                    },
                    partitions: inst
                        .partitions
                        .iter()
                        .copied()
                        .map(PartitionId::new)
                        .collect(),
                });
            }
        }
        Ok(candidates)
    }

    /// v3: every id the controller wants acked must be in this message's
    /// specs, or already running in this scope.
    fn check_ack_satisfiable(
        &self,
        scope: ScopeId,
        candidates: &[Candidate],
        ack: &HashSet<TaskId>,
    ) -> Result<(), ApplyError> {
        for &id in ack {
            let in_specs = candidates.iter().any(|c| c.id == id);
            let running_here = matches!(
                self.slots.get(&id),
                Some(TaskSlot::Running { scope: s, .. }) if *s == scope
            );
            if !in_specs && !running_here {
                return Err(ApplyError::UnsatisfiableAck(id));
            }
        }
        Ok(())
    }

    /// p2 + p3 + v4: build every Spawn/Replace/SetPending task now
    /// (all-or-nothing; a decode failure here means nothing is spawned).
    fn actions_for(
        &self,
        candidates: Vec<Candidate>,
        ack: &HashSet<TaskId>,
        assignment_version: u64,
    ) -> Result<Vec<Action>, ApplyError> {
        candidates
            .into_iter()
            .filter_map(|c| self.action_for(c, ack, assignment_version).transpose())
            .collect()
    }

    fn action_for(
        &self,
        c: Candidate,
        ack: &HashSet<TaskId>,
        assignment_version: u64,
    ) -> Result<Option<Action>, ApplyError> {
        if let Some(TaskSlot::Running { fingerprint, .. }) = self.slots.get(&c.id)
            && *fingerprint == c.fingerprint
        {
            return Ok(None); // Untouched (pre-satisfied for ack)
        }
        if !ack.contains(&c.id) {
            return Err(ApplyError::SpawnNotAcked(c.id));
        }
        let built = self
            .factory
            .build(&c.spec_blob, &c.desc)
            .map_err(ApplyError::Decode)?;
        let pending = PendingStart {
            built,
            fingerprint: c.fingerprint,
            inst: c.desc,
            partitions: c.partitions,
            assignment_version,
        };
        Ok(Some(match self.slots.get(&c.id) {
            None => Action::Spawn { id: c.id, pending },
            Some(TaskSlot::Running { .. }) => Action::Replace { id: c.id, pending },
            Some(TaskSlot::Stopping { .. }) => Action::SetPending {
                id: c.id,
                pending: Some(pending),
            },
        }))
    }

    /// M8: for every slot in `scope` the controller's `desired_set` no
    /// longer names, stop it (Running) or clear its zombie replacement
    /// (Stopping). No-op when `desired_set` is absent (additive).
    fn removals(&self, scope: ScopeId, desired: &Desired) -> Vec<Action> {
        if !desired.is_explicit() {
            return Vec::new();
        }
        self.slots
            .iter()
            .filter(|(id, slot)| slot.scope() == scope && !desired.contains(**id))
            .map(|(id, slot)| match slot {
                TaskSlot::Running { .. } => Action::Stop(*id),
                TaskSlot::Stopping { .. } => Action::SetPending {
                    id: *id,
                    pending: None,
                },
            })
            .collect()
    }

    /// COMMIT (§6 c1-c2): execute stops/clears, spawn each built task,
    /// register the version's pending ack.
    fn commit(&mut self, plan: Plan) {
        let waiting = plan.waiting();
        for action in plan.actions {
            match action {
                Action::Spawn { id, pending } => self.spawn_pending(id, plan.scope, pending),
                Action::Replace { id, pending } => {
                    self.begin_stop(id, StopReason::Replaced, Some(pending));
                }
                Action::SetPending { id, pending } => self.set_pending(id, pending),
                Action::Stop(id) => self.begin_stop(id, StopReason::Unassigned, None),
            }
        }
        self.pending_ack.insert(
            plan.scope,
            PendingAck {
                version: plan.version,
                waiting,
                task_ids: plan.ack_ids,
            },
        );
        self.maybe_ack(plan.scope);
    }

    fn set_pending(&mut self, id: TaskId, pending: Option<PendingStart>) {
        if let Some(TaskSlot::Stopping {
            pending: slot_pending,
            ..
        }) = self.slots.get_mut(&id)
        {
            *slot_pending = pending;
        }
    }

    fn spawn_pending(&mut self, id: TaskId, scope: ScopeId, pending: PendingStart) {
        if self.slots.contains_key(&id) {
            tracing::error!(task_id = id.get(), "plan bug: spawn into occupied slot");
            debug_assert!(false, "plan bug: spawn into occupied slot");
            return;
        }
        let PendingStart {
            built,
            fingerprint,
            inst,
            partitions,
            assignment_version,
        } = pending;
        let grace = built.cancel_grace;
        let completion = built.completion;
        let (reason_tx, reason_rx) = tokio::sync::oneshot::channel();
        let events = self.events_tx.clone();
        let telemetry = self.telemetry_tx.clone();
        let name = format!("task/{}", id.get());
        let ctx_id = id;
        let ctx_scope = scope;
        let ctx_idx = inst.instance_idx;
        let ctx_org = inst.org;
        let handle =
            stair_rt::ServiceTask::spawn_temporary(name, &self.root, move |cancel| async move {
                let ctx = TaskContext {
                    task_id: ctx_id,
                    scope_id: ctx_scope,
                    instance_idx: ctx_idx,
                    org: ctx_org,
                    partitions,
                    cancel,
                    events,
                    telemetry,
                };
                crate::slot::run_slot_body(built.task, ctx, reason_rx).await;
            });
        self.slots.insert(
            id,
            TaskSlot::Running {
                handle,
                fingerprint,
                scope,
                grace,
                completion,
                reason_tx,
                deferred: false,
                serving: false,
                assignment_version,
                parked_stop: false,
            },
        );
    }

    /// Stop one slot under `reason`, moving it into `Stopping` and handing
    /// its join future to the outbox. `pending` is a queued replacement to
    /// spawn once the join completes (`on_stopped`).
    fn begin_stop(&mut self, id: TaskId, reason: StopReason, pending: Option<PendingStart>) {
        let Some(slot) = self.slots.remove(&id) else {
            return;
        };
        match slot {
            TaskSlot::Running {
                handle,
                scope,
                grace,
                reason_tx,
                assignment_version,
                parked_stop,
                ..
            } => {
                let _ = reason_tx.send(reason);
                let abort = handle.abort_handle();
                self.outbox_stops.push(stop_future(id, handle, grace));
                self.slots.insert(
                    id,
                    TaskSlot::Stopping {
                        scope,
                        pending,
                        abort,
                        assignment_version,
                        parked_stop,
                    },
                );
            }
            TaskSlot::Stopping {
                scope,
                abort,
                assignment_version,
                parked_stop,
                ..
            } => {
                self.slots.insert(
                    id,
                    TaskSlot::Stopping {
                        scope,
                        pending,
                        abort,
                        assignment_version,
                        parked_stop,
                    },
                );
            }
        }
    }

    /// Stop every slot in `scope` under `reason`; returns the stopped ids
    /// for the caller to track (`ResetScope`) or discard (`DropScope`, S4).
    fn stop_scope(&mut self, scope: ScopeId, reason: StopReason) -> Vec<TaskId> {
        let ids: Vec<TaskId> = self
            .slots
            .iter()
            .filter(|(_, s)| s.scope() == scope)
            .map(|(id, _)| *id)
            .collect();
        for &id in &ids {
            self.begin_stop(id, reason, None);
        }
        ids
    }

    pub(crate) fn drop_scope_sync(&mut self, scope: ScopeId) {
        self.pending_ack.remove(&scope);
        self.scope_resets.remove(&scope);
        self.stop_scope(scope, StopReason::ScopeDropped);
    }

    pub(crate) fn reset_scope_sync(&mut self, scope: ScopeId) {
        self.pending_ack.remove(&scope);
        let ids = self.stop_scope(scope, StopReason::ScopeReset);
        if ids.is_empty() {
            self.emit(wire::reset_ack(scope, None));
            return;
        }
        self.scope_resets.insert(
            scope,
            ScopeReset {
                remaining: ids.into_iter().collect(),
                root_error: None,
            },
        );
    }

    // -- events / stops (§7, §8.2) ------------------------------------------

    pub(crate) fn on_event(&mut self, ev: TaskEvent) {
        match ev {
            TaskEvent::Started { task_id } => {
                if let Some(scope) = self.scope_of(task_id) {
                    if let Some(pending) = self.pending_ack.get_mut(&scope) {
                        pending.waiting.remove(&task_id);
                    }
                    self.maybe_ack(scope);
                }
            }
            TaskEvent::Failed { task_id, error, .. } => {
                self.on_terminal_failure(task_id, error);
            }
            TaskEvent::Panicked {
                task_id,
                phase,
                message,
            } => {
                if phase == PanicPhase::Stop
                    && matches!(self.slots.get(&task_id), Some(TaskSlot::Stopping { .. }))
                {
                    tracing::warn!(task_id = task_id.get(), "stop panicked; join is the signal");
                    self.note_reset_error(task_id, &message);
                    return;
                }
                self.on_terminal_failure(task_id, TaskError::new(message));
            }
            TaskEvent::RunExited { task_id } => {
                let Some(TaskSlot::Running {
                    completion,
                    scope,
                    deferred,
                    ..
                }) = self.slots.get(&task_id)
                else {
                    return;
                };
                let completion = *completion;
                let scope = *scope;
                let was_deferred = *deferred;
                match completion {
                    CompletionPolicy::Completes => {
                        if !was_deferred {
                            self.emit(wire::completed(task_id, scope));
                        }
                        self.begin_stop(task_id, StopReason::WorkerShutdown, None);
                    }
                    CompletionPolicy::RunsUntilCancelled => {
                        self.on_terminal_failure(task_id, unexpected_exit_error());
                    }
                }
            }
            TaskEvent::Step {
                task_id,
                object,
                outcome,
            } => {
                let Some(TaskSlot::Running { scope, .. }) = self.slots.get(&task_id) else {
                    return;
                };
                let scope = *scope;
                self.emit(wire::step(task_id, scope, &object, outcome));
            }
            TaskEvent::Deferred { task_id, missing } => {
                let Some(TaskSlot::Running {
                    scope, deferred, ..
                }) = self.slots.get_mut(&task_id)
                else {
                    return;
                };
                *deferred = true;
                let scope = *scope;
                self.emit(wire::deferred(task_id, scope, missing));
            }
            TaskEvent::Serving { task_id } => {
                let Some(TaskSlot::Running { scope, serving, .. }) = self.slots.get_mut(&task_id)
                else {
                    return;
                };
                if std::mem::replace(serving, true) {
                    return;
                }
                let scope = *scope;
                self.emit(wire::serving(task_id, scope));
            }
            TaskEvent::Stopped { task_id } => self.park_stop(task_id),
        }
    }

    fn park_stop(&mut self, id: TaskId) {
        match self.slots.get_mut(&id) {
            Some(
                TaskSlot::Running { parked_stop, .. } | TaskSlot::Stopping { parked_stop, .. },
            ) => {
                *parked_stop = true;
            }
            None => {}
        }
    }

    fn on_terminal_failure(&mut self, task_id: TaskId, error: TaskError) {
        match self.slots.get(&task_id) {
            Some(TaskSlot::Stopping { .. }) => {
                tracing::warn!(
                    task_id = task_id.get(),
                    "terminal event on stopping slot; join is the signal"
                );
                self.note_reset_error(task_id, &error.to_string());
            }
            Some(TaskSlot::Running { scope, .. }) => {
                let scope = *scope;
                tracing::warn!(
                    task_id = task_id.get(),
                    scope = scope.get(),
                    error = %error,
                    object_name = error.object_name.as_str(),
                    sqlstate = error.sqlstate.as_str(),
                    redacted_message = error.redacted_message.as_str(),
                    retry_hint = ?error.retry_hint,
                    "task failed"
                );
                if self
                    .pending_ack
                    .get(&scope)
                    .is_some_and(|pending| pending.waiting.contains(&task_id))
                {
                    self.pending_ack.remove(&scope);
                }
                self.emit(wire::failure(scope, Some(task_id.get()), &error));
                self.begin_stop(task_id, StopReason::Failing, None);
            }
            None => {}
        }
    }

    fn note_reset_error(&mut self, task_id: TaskId, error: &str) {
        let Some(scope) = self.scope_of(task_id) else {
            return;
        };
        self.note_reset_error_scope(scope, error);
    }

    fn note_reset_error_scope(&mut self, scope: ScopeId, error: &str) {
        if let Some(sr) = self.scope_resets.get_mut(&scope)
            && sr.root_error.is_none()
        {
            sr.root_error = Some(error.to_owned());
        }
    }

    fn scope_of(&self, id: TaskId) -> Option<ScopeId> {
        self.slots.get(&id).map(TaskSlot::scope)
    }

    pub(crate) fn on_stopped(&mut self, id: TaskId, outcome: StopOutcome) {
        let Some(TaskSlot::Stopping {
            scope,
            pending,
            parked_stop,
            ..
        }) = self.slots.remove(&id)
        else {
            return;
        };
        match outcome {
            StopOutcome::Aborted => {
                self.emit(wire::failure(
                    scope,
                    Some(id.get()),
                    &cancel_timeout_error(),
                ));
                self.note_reset_error_scope(scope, "cancel timeout");
            }
            StopOutcome::Panicked => {
                self.note_reset_error_scope(scope, "task panicked");
            }
            StopOutcome::Joined => {}
        }
        if self.responses.is_some() && !matches!(outcome, StopOutcome::Panicked) && parked_stop {
            self.emit(wire::task_stopped(id, scope));
        }
        if let Some(pending) = pending {
            self.spawn_pending(id, scope, pending);
        }
        if let Some(sr) = self.scope_resets.get_mut(&scope) {
            sr.remaining.remove(&id);
            if sr.remaining.is_empty() {
                let root_error = sr.root_error.take();
                self.scope_resets.remove(&scope);
                self.emit(wire::reset_ack(scope, root_error));
            }
        }
    }

    // -- full reset / shutdown teardown (§8.3, §8.4, H3) --------------------

    /// r1 + r2 / shutdown steps 1-2: pre-poison (reset only), cancel every
    /// slot in one pass, no awaits. `TaskHost` flushes the outbox and joins
    /// the returned handles under one deadline — the drain itself never
    /// happens inside `HostCore` (H1: `stopping` never enters this type).
    fn begin_teardown(&mut self, reason: StopReason, grace: Duration) -> Vec<AbortHandle> {
        let mut aborts = Vec::new();
        let ids: Vec<TaskId> = self.slots.keys().copied().collect();
        for id in ids {
            match self.slots.remove(&id) {
                Some(TaskSlot::Running {
                    handle, reason_tx, ..
                }) => {
                    let _ = reason_tx.send(reason);
                    aborts.push(handle.abort_handle());
                    self.outbox_stops.push(stop_future(id, handle, grace));
                }
                Some(TaskSlot::Stopping { abort, .. }) => aborts.push(abort),
                None => {}
            }
        }
        self.pending_ack.clear();
        self.scope_resets.clear();
        aborts
    }

    /// Full reset, r1-r2: drop `responses` before any slot is cancelled (H4) —
    /// the incoming stream, not this one, will own it.
    pub(crate) fn begin_reset(&mut self, grace: Duration) -> Vec<AbortHandle> {
        self.responses = None;
        self.begin_teardown(StopReason::WorkerReset, grace)
    }

    /// Shutdown steps 1-2. `responses` is left alone — the *current* stream,
    /// if any, still needs it to receive `Shutdown` after the drain.
    pub(crate) fn begin_shutdown(&mut self, grace: Duration) -> Vec<AbortHandle> {
        self.begin_teardown(StopReason::WorkerShutdown, grace)
    }

    /// r4 + r5: once the caller's drain has joined every future the outbox
    /// produced, discard is already complete (`begin_teardown` never
    /// reinserted the removed slots) — this only rebuilds channel identity
    /// so a stale post-abort event can never reach a post-reset `TaskId`.
    pub(crate) fn finish_reset(
        &mut self,
        init: &pb::worker::Init,
    ) -> (
        mpsc::UnboundedReceiver<TaskEvent>,
        mpsc::Receiver<TaskTelemetry>,
    ) {
        debug_assert!(
            self.slots.is_empty(),
            "reset must fully drain before finish_reset"
        );
        self.worker_id = Some(WorkerId::new(init.worker_id));
        self.config_epoch = Some(init.config_epoch);
        let (events_tx, events_rx) = mpsc::unbounded_channel();
        let (telemetry_tx, telemetry_rx) = mpsc::channel(self.cfg.telemetry_capacity);
        self.events_tx = events_tx;
        self.telemetry_tx = telemetry_tx;
        (events_rx, telemetry_rx)
    }
}

/// v2: every id named in this message's specs must also be in
/// `desired_set`, when the controller sent one.
fn check_contradictory(candidates: &[Candidate], desired: &Desired) -> Result<(), ApplyError> {
    if desired.is_explicit() && candidates.iter().any(|c| !desired.contains(c.id)) {
        return Err(ApplyError::ContradictoryAssignment);
    }
    Ok(())
}

impl<F: TaskFactory> SessionHandler for HostCore<F> {
    async fn reset(&mut self, _init: &pb::worker::Init) {
        // `TaskHost::on_host_op` already ran the full teardown
        // (`begin_reset` → drain → `finish_reset`) before this session was
        // even constructed — rule 2 ("reset awaited before InitAck") is
        // satisfied by construction order, not by this call.
        debug_assert!(
            self.slots.is_empty(),
            "host must reset before handing Init to the session"
        );
    }

    async fn apply(&mut self, assign: pb::worker::AssignTasks, out: ResponseSender) {
        self.responses = Some(out);
        self.apply_sync(assign);
    }

    async fn drop_scope(&mut self, scope: ScopeId, out: ResponseSender) {
        self.responses = Some(out);
        self.drop_scope_sync(scope);
    }

    async fn reset_scope(&mut self, scope: ScopeId, out: ResponseSender) {
        self.responses = Some(out);
        self.reset_scope_sync(scope);
    }
}

// ---------------------------------------------------------------------------
// Wire response construction (S5) — one place per response variant.
// ---------------------------------------------------------------------------

mod wire {
    use stair_control::ids::{ScopeId, TaskId};
    use stair_control::pb;
    pub(super) use stair_control::pb::worker::worker_control_response::Response as WireResponse;
    use stair_control::pb::worker::{Completed, TaskProgress, task_progress};

    use crate::task::{RetryHint, StepOutcome, TaskError, TaskTelemetry};

    pub(super) fn ack(version: u64, scope: ScopeId, task_ids: Vec<u64>) -> WireResponse {
        WireResponse::AssignmentAck(pb::worker::AssignmentAck {
            assignment_version: version,
            scope_id: scope.get(),
            task_ids,
        })
    }

    pub(super) fn failure(scope: ScopeId, task_id: Option<u64>, error: &TaskError) -> WireResponse {
        let retry_hint = match error.retry_hint {
            RetryHint::Retryable => pb::worker::RetryHint::Retryable as i32,
            RetryHint::Permanent => pb::worker::RetryHint::Permanent as i32,
        };
        WireResponse::ScopeFailure(pb::worker::ScopeFailure {
            scope_id: scope.get(),
            task_id,
            error: error.to_string(),
            score: 0,
            object_name: error.object_name.clone(),
            sqlstate: error.sqlstate.clone(),
            redacted_message: error.redacted_message.clone(),
            retry_hint,
        })
    }

    pub(super) fn completed(task_id: TaskId, scope: ScopeId) -> WireResponse {
        WireResponse::Progress(TaskProgress {
            task_id: task_id.get(),
            scope_id: scope.get(),
            progress: Some(task_progress::Progress::Completed(Completed {})),
        })
    }

    pub(super) fn step(
        task_id: TaskId,
        scope: ScopeId,
        object: &str,
        outcome: StepOutcome,
    ) -> WireResponse {
        let proto_outcome = match outcome {
            StepOutcome::Created => pb::worker::StepOutcome::Created as i32,
            StepOutcome::Existed => pb::worker::StepOutcome::Existed as i32,
            StepOutcome::Recreated => pb::worker::StepOutcome::Recreated as i32,
        };
        WireResponse::Progress(TaskProgress {
            task_id: task_id.get(),
            scope_id: scope.get(),
            progress: Some(task_progress::Progress::Step(pb::worker::Step {
                object: object.to_owned(),
                outcome: proto_outcome,
            })),
        })
    }

    pub(super) fn deferred(task_id: TaskId, scope: ScopeId, missing: Vec<String>) -> WireResponse {
        WireResponse::Progress(TaskProgress {
            task_id: task_id.get(),
            scope_id: scope.get(),
            progress: Some(task_progress::Progress::Deferred(pb::worker::Deferred {
                missing,
            })),
        })
    }

    pub(super) fn serving(task_id: TaskId, scope: ScopeId) -> WireResponse {
        WireResponse::Progress(TaskProgress {
            task_id: task_id.get(),
            scope_id: scope.get(),
            progress: Some(task_progress::Progress::Serving(pb::worker::Serving {})),
        })
    }

    pub(super) fn metrics(t: TaskTelemetry) -> WireResponse {
        WireResponse::Progress(TaskProgress {
            task_id: t.task_id.get(),
            scope_id: t.scope_id.get(),
            progress: Some(task_progress::Progress::Metrics(t.metrics.to_vec())),
        })
    }

    pub(super) fn reset_ack(scope: ScopeId, root_error: Option<String>) -> WireResponse {
        WireResponse::ScopeResetAck(pb::worker::ScopeResetAck {
            scope_id: scope.get(),
            root_error,
        })
    }

    pub(super) fn shutdown() -> WireResponse {
        WireResponse::Shutdown(pb::worker::Shutdown {})
    }

    pub(super) fn task_stopped(task_id: TaskId, scope: ScopeId) -> WireResponse {
        WireResponse::TaskStopped(pb::worker::TaskStopped {
            task_id: task_id.get(),
            scope_id: scope.get(),
        })
    }
}

#[cfg(test)]
#[path = "core_tests.rs"]
mod tests;
