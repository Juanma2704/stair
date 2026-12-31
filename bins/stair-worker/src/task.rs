// SPDX-License-Identifier: Apache-2.0
//! Task / factory / context contracts (`PHASE1_P1.5_WORKER_HOST.md` §9).

use std::fmt;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use stair_control::ids::{ScopeId, TaskId};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

/// Opaque spec blob the factory decodes. Host never inspects it.
pub type SpecBytes = Bytes;

/// Organisation identity from the wire `TaskInstance.org_id`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct OrgId(String);

impl OrgId {
    /// Wrap a wire org id.
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    /// Borrow the inner string.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for OrgId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Kafka / assignment partition id. Authoritative only on [`TaskContext`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PartitionId(u32);

impl PartitionId {
    /// Wrap a wire partition.
    pub const fn new(id: u32) -> Self {
        Self(id)
    }

    /// Inner value.
    pub const fn get(self) -> u32 {
        self.0
    }
}

/// Why the host is tearing this instance down.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopReason {
    /// Removed from `desired_set`.
    Unassigned,
    /// Fingerprint changed; replacement will start after this stop.
    Replaced,
    /// `DropScope`.
    ScopeDropped,
    /// `ResetScope`.
    ScopeReset,
    /// Full worker reset (`Init` on a new stream).
    WorkerReset,
    /// Process shutdown.
    WorkerShutdown,
    /// `start`/`run` returned `Err`.
    Failing,
}

/// Teardown report. Carries nothing: the position lives in `writer_progress`.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct StopReport {}

/// How `run()` returning `Ok` before cancel is interpreted (S11).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompletionPolicy {
    /// Provision-shaped: `Ok` ⇒ `TaskProgress{Completed}`.
    Completes,
    /// Streaming-shaped: `Ok` before cancel ⇒ `ScopeFailure{UnexpectedExit}`.
    RunsUntilCancelled,
}

/// Factory output: the body plus per-kind policy the trait cannot carry.
pub struct BuiltTask {
    /// Task body.
    pub task: Box<dyn Task>,
    /// `stop()` join grace; default is [`crate::config::DEFAULT_CANCEL_GRACE`].
    pub cancel_grace: Duration,
    /// How a clean `run()` return is classified.
    pub completion: CompletionPolicy,
}

/// What the factory sees. Partition-free by construction (D15).
#[derive(Debug, Clone)]
pub struct InstanceDesc {
    /// Packed task id.
    pub task_id: TaskId,
    /// Instance index inside the spec.
    pub instance_idx: u32,
    /// Org from the wire instance.
    pub org: OrgId,
    /// Opaque per-instance config.
    pub config_blob: Bytes,
}

/// What the body sees. [`TaskContext::partitions`] is the sole partition source.
pub struct TaskContext {
    /// Packed task id.
    pub task_id: TaskId,
    /// Scope this instance belongs to.
    pub scope_id: ScopeId,
    /// Instance index.
    pub instance_idx: u32,
    /// Org from the wire instance.
    pub org: OrgId,
    /// Authoritative partition list from the wire `TaskInstance`.
    pub partitions: Vec<PartitionId>,
    /// Slot cancel token (child of the host root).
    pub cancel: CancellationToken,
    /// Lossless events (state-changing).
    pub events: mpsc::UnboundedSender<TaskEvent>,
    /// Droppable metrics.
    pub telemetry: mpsc::Sender<TaskTelemetry>,
}

impl TaskContext {
    /// A cloneable handle a task, or an inner runner, uses to say it serves.
    pub fn serving(&self) -> ServingSignal {
        ServingSignal(Some((self.task_id, self.events.clone())))
    }
}

/// Tells the host this instance is serving. Call only after claiming what the task owns.
#[derive(Clone)]
pub struct ServingSignal(Option<(TaskId, mpsc::UnboundedSender<TaskEvent>)>);

impl ServingSignal {
    /// Never blocks, never fails. Safe to call more than once; the host relays the first.
    pub fn notify(&self) {
        if let Some((task_id, events)) = &self.0 {
            let _ = events.send(TaskEvent::Serving { task_id: *task_id });
        }
    }

    /// A signal nobody hears. For tests that do not observe serving.
    pub const fn detached() -> Self {
        Self(None)
    }
}

#[cfg(any(test, feature = "test-util"))]
impl ServingSignal {
    /// A signal and the receiver that hears it.
    pub fn listening() -> (Self, mpsc::UnboundedReceiver<TaskEvent>) {
        let (events, heard) = mpsc::unbounded_channel();
        (Self(Some((TaskId::from_packed(1), events))), heard)
    }
}

/// Lossless task → host events (unbounded).
#[derive(Debug)]
pub enum TaskEvent {
    /// `start()` returned `Ok`.
    Started {
        /// Task that started.
        task_id: TaskId,
    },
    /// `start()`/`run()` returned `Err`.
    Failed {
        /// Task that failed.
        task_id: TaskId,
        /// Which method failed.
        phase: FailPhase,
        /// Error from the body.
        error: TaskError,
    },
    /// Caught panic in start/run or in `stop`.
    Panicked {
        /// Task that panicked.
        task_id: TaskId,
        /// Where the panic was caught.
        phase: PanicPhase,
        /// Best-effort payload string.
        message: String,
    },
    /// `run()` returned `Ok` (host applies [`CompletionPolicy`]).
    RunExited {
        /// Task that returned.
        task_id: TaskId,
    },
    /// One object successfully processed (lossless; does not flip phase).
    Step {
        /// Task emitting the step.
        task_id: TaskId,
        /// Already-sanitised `ObjectName` of the processed object.
        object: String,
        /// How the object was handled.
        outcome: StepOutcome,
    },
    /// Run completed but dependencies were missing; stay Provisioning (lossless).
    Deferred {
        /// Task emitting the deferral.
        task_id: TaskId,
        /// `ObjectName`s of absent join-MV dependencies.
        missing: Vec<String>,
    },
    /// Long-running task is serving (D6); host relays the first one per run.
    Serving {
        /// Task that serves.
        task_id: TaskId,
    },
    /// `stop()` returned; host emits wire `TaskStopped` on join.
    Stopped {
        /// Task that stopped.
        task_id: TaskId,
    },
}

/// Which fallible method returned `Err`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailPhase {
    /// `Task::start`.
    Start,
    /// `Task::run`.
    Run,
}

/// Which phase a caught panic occurred in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PanicPhase {
    /// Panic in `start` or `run` (stop was skipped, H10).
    StartOrRun,
    /// Panic in `stop` after a clean start/run return.
    Stop,
}

/// Droppable metrics-style progress.
#[derive(Debug, Clone)]
pub struct TaskTelemetry {
    /// Task emitting the metric.
    pub task_id: TaskId,
    /// Scope of that task.
    pub scope_id: ScopeId,
    /// Opaque metrics blob.
    pub metrics: Bytes,
}

/// Retry policy emitted by the task body on failure.
///
/// The host maps this to the wire `RetryHint`. `UNSPECIFIED` is never emitted
/// by the host; a receiver treats it as `Permanent` (design §8).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryHint {
    /// Controller should re-assign after back-off.
    Retryable,
    /// Controller should move the scope to `Failed` permanently.
    Permanent,
}

/// How a single provisioned object was handled (maps to proto `StepOutcome`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StepOutcome {
    /// Object was created by this run.
    Created,
    /// Object already existed; `IF NOT EXISTS` was a no-op.
    Existed,
    /// Object was dropped and re-created (`Recreate` action).
    Recreated,
}

/// Recoverable body error with structured DDL fields.
///
/// [`Display`] returns `message`, which is what the wire `error` field carries.
/// Host-originated failures (panic, cancel timeout, unexpected exit, decode
/// failures, fake-task errors) use [`TaskError::new`] and carry empty DDL
/// fields with `retry_hint = Permanent`.
///
/// [`Display`]: std::fmt::Display
#[derive(Debug, Clone, thiserror::Error)]
#[error("{message}")]
pub struct TaskError {
    /// The wire `error`.
    pub message: String,
    pub(crate) object_name: String,
    /// SQLSTATE, or empty.
    pub sqlstate: String,
    pub(crate) redacted_message: String,
    /// Whether a retry may succeed.
    pub retry_hint: RetryHint,
    stop: bool,
}

impl TaskError {
    /// Construct a host-originated failure: lowercase, unpunctuated `msg`,
    /// empty DDL fields, `Permanent` retry hint.
    pub fn new(msg: impl Into<String>) -> Self {
        Self {
            message: msg.into(),
            object_name: String::new(),
            sqlstate: String::new(),
            redacted_message: String::new(),
            retry_hint: RetryHint::Permanent,
            stop: false,
        }
    }

    /// Stop the task. `message` is the wire `error`.
    pub fn stop(message: impl Into<String>, retry_hint: RetryHint) -> Self {
        Self {
            message: message.into(),
            object_name: String::new(),
            sqlstate: String::new(),
            redacted_message: String::new(),
            retry_hint,
            stop: true,
        }
    }

    /// Mark an existing error as a task stop. The retry hint is unchanged.
    pub fn into_stop(mut self) -> Self {
        self.stop = true;
        self
    }

    /// True when the task must stop.
    pub fn stops_task(&self) -> bool {
        self.stop
    }

    /// Construct a DDL-shaped failure.
    ///
    /// `message` is set to `redacted_message` (design §6.1: for DDL, `error`
    /// on the wire is a copy of `redacted_message`). Never include rendered
    /// SQL or raw RisingWave error text.
    pub fn ddl(
        object_name: impl Into<String>,
        sqlstate: impl Into<String>,
        redacted_message: impl Into<String>,
        retry_hint: RetryHint,
    ) -> Self {
        let redacted_message = redacted_message.into();
        Self {
            message: redacted_message.clone(),
            object_name: object_name.into(),
            sqlstate: sqlstate.into(),
            redacted_message,
            retry_hint,
            stop: false,
        }
    }
}

/// Factory decode / build failure (apply-time `ScopeFailure`).
#[derive(Debug, Clone, thiserror::Error)]
#[error("{0}")]
pub struct SpecError(String);

impl SpecError {
    /// Construct from a lowercase, unpunctuated message.
    pub fn new(msg: impl Into<String>) -> Self {
        Self(msg.into())
    }
}

/// One running instance. `#[async_trait]` stays: three `async fn`s are not
/// dyn-compatible under native AFIT.
#[async_trait]
pub trait Task: Send + 'static {
    /// Acquire resources. `Ok` ⇒ ackable.
    async fn start(&mut self, ctx: &TaskContext) -> Result<(), TaskError>;
    /// Run until `ctx.cancel` fires. Must observe cancellation.
    async fn run(&mut self, ctx: &TaskContext) -> Result<(), TaskError>;
    /// Ordered teardown under the host's deadline. Never called after a panic.
    async fn stop(&mut self, reason: StopReason) -> Result<StopReport, TaskError>;
}

/// Builds a [`BuiltTask`] from a spec blob and partition-free instance desc.
pub trait TaskFactory: Send + Sync + 'static {
    /// Decode is the factory's job — a malformed blob is an apply-time
    /// `ScopeFailure`, never a mid-run panic.
    fn build(&self, spec: &SpecBytes, inst: &InstanceDesc) -> Result<BuiltTask, SpecError>;
}

/// Factory used as a last-resort default; returns an error for every spec.
#[allow(dead_code)]
pub(crate) struct UnregisteredFactory;

impl TaskFactory for UnregisteredFactory {
    fn build(&self, _spec: &SpecBytes, _inst: &InstanceDesc) -> Result<BuiltTask, SpecError> {
        Err(SpecError::new("no task kinds registered"))
    }
}

pub(crate) fn panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_owned()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "task panicked".to_owned()
    }
}
