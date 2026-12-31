// SPDX-License-Identifier: Apache-2.0
//! Slot map entries and the per-task spawn body (`PHASE1_P1.5_WORKER_HOST.md` §9.1).

use std::collections::hash_map::DefaultHasher;
use std::future::Future;
use std::hash::Hasher;
use std::pin::Pin;
use std::time::Duration;

use stair_control::ids::{ScopeId, TaskId};
use stair_rt::{ServiceTask, StopOutcome, catch_unwind_async};
use tokio::sync::{mpsc, oneshot};

use crate::task::{
    BuiltTask, CompletionPolicy, FailPhase, InstanceDesc, PanicPhase, PartitionId, StopReason,
    StopReport, Task, TaskContext, TaskError, TaskEvent, panic_message,
};

/// Join future parked in `stopping`: never a `JoinSet`.
pub(crate) type StopFuture = Pin<Box<dyn Future<Output = (TaskId, StopOutcome)> + Send>>;

/// In-process fingerprint over `spec_blob ‖ config_blob ‖ sorted partitions`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Fingerprint(u64);

impl Fingerprint {
    pub(crate) fn compute(spec_blob: &[u8], config_blob: &[u8], partitions: &[u32]) -> Self {
        let mut hasher = DefaultHasher::new();
        hasher.write_u64(spec_blob.len() as u64);
        hasher.write(spec_blob);
        hasher.write_u64(config_blob.len() as u64);
        hasher.write(config_blob);
        let mut parts = partitions.to_vec();
        parts.sort_unstable();
        hasher.write_u64(parts.len() as u64);
        for p in parts {
            hasher.write_u32(p);
        }
        Self(hasher.finish())
    }
}

/// Replacement waiting for the outgoing instance to join.
pub(crate) struct PendingStart {
    pub built: BuiltTask,
    pub fingerprint: Fingerprint,
    pub inst: InstanceDesc,
    pub partitions: Vec<PartitionId>,
    pub assignment_version: u64,
}

/// One map entry. Flat: scope lives here, not as a nested map (H7).
pub(crate) enum TaskSlot {
    Running {
        handle: ServiceTask,
        fingerprint: Fingerprint,
        scope: ScopeId,
        grace: Duration,
        completion: CompletionPolicy,
        reason_tx: oneshot::Sender<StopReason>,
        /// Set when the task emits [`TaskEvent::Deferred`]; suppresses
        /// `Completed` synthesis on `RunExited` (S11 amendment).
        deferred: bool,
        /// Set on the first [`TaskEvent::Serving`] of this run; later ones relay nothing.
        serving: bool,
        /// Version of the `AssignTasks` that spawned this slot.
        assignment_version: u64,
        /// Parked [`TaskEvent::Stopped`] until join.
        parked_stop: bool,
    },
    Stopping {
        scope: ScopeId,
        pending: Option<PendingStart>,
        abort: tokio::task::AbortHandle,
        assignment_version: u64,
        parked_stop: bool,
    },
}

impl TaskSlot {
    pub(crate) fn scope(&self) -> ScopeId {
        match self {
            TaskSlot::Running { scope, .. } | TaskSlot::Stopping { scope, .. } => *scope,
        }
    }
}

/// Slot body: `stop()` on Ok/Err only; never after a start/run panic (H10 / S4).
pub(crate) async fn run_slot_body(
    mut task: Box<dyn Task>,
    ctx: TaskContext,
    mut reason_rx: oneshot::Receiver<StopReason>,
) {
    let task_id = ctx.task_id;
    let events = ctx.events.clone();

    let outcome = catch_unwind_async(async {
        if let Err(error) = task.start(&ctx).await {
            let _ = events.send(TaskEvent::Failed {
                task_id,
                phase: FailPhase::Start,
                error,
            });
            emit_stopped(
                &events,
                task_id,
                catch_unwind_async(task.stop(StopReason::Failing)).await,
            );
            return;
        }
        let _ = events.send(TaskEvent::Started { task_id });
        let run_out = task.run(&ctx).await;
        let reason = reason_rx.try_recv().unwrap_or(match &run_out {
            Ok(()) => StopReason::WorkerShutdown,
            Err(_) => StopReason::Failing,
        });
        emit_stopped(
            &events,
            task_id,
            catch_unwind_async(task.stop(reason)).await,
        );
        match run_out {
            Ok(()) => {
                let _ = events.send(TaskEvent::RunExited { task_id });
            }
            Err(error) => {
                let _ = events.send(TaskEvent::Failed {
                    task_id,
                    phase: FailPhase::Run,
                    error,
                });
            }
        }
    })
    .await;

    if let Err(payload) = outcome {
        let _ = events.send(TaskEvent::Panicked {
            task_id,
            phase: PanicPhase::StartOrRun,
            message: panic_message(payload),
        });
    }
}

fn emit_stopped(
    events: &mpsc::UnboundedSender<TaskEvent>,
    task_id: TaskId,
    stop_out: Result<Result<StopReport, TaskError>, Box<dyn std::any::Any + Send>>,
) {
    match stop_out {
        Ok(_) => {
            let _ = events.send(TaskEvent::Stopped { task_id });
        }
        Err(payload) => {
            let _ = events.send(TaskEvent::Panicked {
                task_id,
                phase: PanicPhase::Stop,
                message: panic_message(payload),
            });
        }
    }
}

/// Build the stop future that joins `handle` under `grace` (abort on expiry).
pub(crate) fn stop_future(id: TaskId, handle: ServiceTask, grace: Duration) -> StopFuture {
    Box::pin(async move { (id, handle.shutdown_within(grace).await) })
}

/// Unexpected-exit error string (S11).
pub(crate) fn unexpected_exit_error() -> TaskError {
    TaskError::new("task exited unexpectedly")
}

/// Cancel-timeout error string.
pub(crate) fn cancel_timeout_error() -> TaskError {
    TaskError::new("cancel timeout")
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use stair_control::ids::{ScopeId, TaskId};
    use stair_rt::{CancellationToken, ServiceTask};
    use tokio::sync::{mpsc, oneshot};

    use super::*;
    use crate::config::TELEMETRY_CAPACITY;
    use crate::fake::{FakeFactory, FakeScript, RunScript, StartScript, StopScript};
    use crate::task::{CompletionPolicy, OrgId, TaskContext, TaskFactory};

    fn ctx(
        id: TaskId,
        events: mpsc::UnboundedSender<TaskEvent>,
        cancel: CancellationToken,
    ) -> TaskContext {
        let (tel_tx, _tel_rx) = mpsc::channel(TELEMETRY_CAPACITY);
        TaskContext {
            task_id: id,
            scope_id: ScopeId::new(1),
            instance_idx: id.instance_idx(),
            org: OrgId::new("org"),
            partitions: Vec::new(),
            cancel,
            events,
            telemetry: tel_tx,
        }
    }

    async fn run_script(script: FakeScript) -> Vec<crate::fake::SlotLog> {
        let log = Arc::new(Mutex::new(Vec::new()));
        let factory = FakeFactory::with_log(Arc::clone(&log));
        let id = TaskId::new(1, 0);
        factory.set_script(id, script);
        let built = factory
            .build(
                &bytes::Bytes::new(),
                &InstanceDesc {
                    task_id: id,
                    instance_idx: 0,
                    org: OrgId::new("org"),
                    config_blob: bytes::Bytes::new(),
                },
            )
            .unwrap();
        let root = CancellationToken::new();
        let (events_tx, mut events_rx) = mpsc::unbounded_channel();
        let (reason_tx, reason_rx) = oneshot::channel();
        let ctx = ctx(id, events_tx, root.child_token());
        let slot = ServiceTask::spawn_temporary("task/1", &root, move |token| async move {
            let mut ctx = ctx;
            ctx.cancel = token;
            run_slot_body(built.task, ctx, reason_rx).await;
        });
        let _ = reason_tx;
        let _ = slot.shutdown_within(Duration::from_secs(2)).await;
        while events_rx.try_recv().is_ok() {}
        log.lock().unwrap().clone()
    }

    #[tokio::test]
    async fn slot_body_start_ok_run_hold_stop_fast() {
        let log = run_script(FakeScript {
            start: StartScript::Ok,
            run: RunScript::Hold,
            stop: StopScript::Fast,
            completion: CompletionPolicy::RunsUntilCancelled,
            cancel_grace: Duration::from_secs(1),
        })
        .await;
        assert!(
            log.iter()
                .any(|e| matches!(e, crate::fake::SlotLog::Start(_)))
        );
        assert!(
            log.iter()
                .any(|e| matches!(e, crate::fake::SlotLog::Stop(_, _)))
        );
    }

    #[tokio::test]
    async fn panic_is_scoped_and_stop_is_not_called() {
        let log = run_script(FakeScript {
            start: StartScript::Ok,
            run: RunScript::Panic,
            stop: StopScript::Fast,
            completion: CompletionPolicy::RunsUntilCancelled,
            cancel_grace: Duration::from_secs(1),
        })
        .await;
        assert!(
            log.iter()
                .any(|e| matches!(e, crate::fake::SlotLog::Start(_)))
        );
        assert!(
            log.iter()
                .any(|e| matches!(e, crate::fake::SlotLog::Run(_)))
        );
        assert!(
            !log.iter()
                .any(|e| matches!(e, crate::fake::SlotLog::Stop(_, _))),
            "S4: stop must not run after a start/run panic"
        );
    }

    #[tokio::test]
    async fn start_err_still_calls_stop() {
        let log = run_script(FakeScript {
            start: StartScript::Err,
            run: RunScript::Hold,
            stop: StopScript::Fast,
            completion: CompletionPolicy::RunsUntilCancelled,
            cancel_grace: Duration::from_secs(1),
        })
        .await;
        assert!(
            log.iter()
                .any(|e| matches!(e, crate::fake::SlotLog::Start(_)))
        );
        assert!(
            log.iter()
                .any(|e| matches!(e, crate::fake::SlotLog::Stop(_, _)))
        );
    }

    #[test]
    fn fingerprint_is_stable() {
        let a = Fingerprint::compute(b"spec", b"cfg", &[2, 1]);
        let b = Fingerprint::compute(b"spec", b"cfg", &[1, 2]);
        assert_eq!(a, b);
        let c = Fingerprint::compute(b"spec", b"other", &[1, 2]);
        assert_ne!(a, c);
    }
}
