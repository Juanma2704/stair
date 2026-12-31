// SPDX-License-Identifier: Apache-2.0
//! Scriptable [`TaskFactory`] for host tests (`PHASE1_P1.5_WORKER_HOST.md` §13).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use stair_control::ids::TaskId;

use crate::config::DEFAULT_CANCEL_GRACE;
use crate::task::{
    BuiltTask, CompletionPolicy, InstanceDesc, SpecBytes, SpecError, StepOutcome, StopReason,
    StopReport, Task, TaskContext, TaskError, TaskEvent, TaskFactory,
};

/// Ordered slot-body log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SlotLog {
    /// `start()` entered.
    Start(TaskId),
    /// `run()` entered.
    Run(TaskId),
    /// `stop()` entered.
    Stop(TaskId, StopReason),
}

/// `start()` script.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartScript {
    /// Return `Ok`.
    Ok,
    /// Return `Err`.
    Err,
    /// Never return.
    Hang,
}

/// `run()` script.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunScript {
    /// Wait for cancel, then `Ok`.
    Hold,
    /// Return `Ok` immediately.
    Complete,
    /// Return `Err`.
    Err,
    /// Panic.
    Panic,
    /// Flood telemetry then hold (progress-channel law).
    Flood,
    /// Call `notify` twice, then wait for cancel (proves the host relays one).
    ServeThenHold,
    /// Call `notify` once, then return `Ok` (proves serving leaves completion alone).
    ServeThenExit,
    /// Emit [`TaskEvent::Deferred`] with the given missing names, then return `Ok`.
    Defer {
        /// `ObjectName`s to report as missing.
        missing: Vec<String>,
    },
    /// Emit one [`TaskEvent::Step`] then return `Ok` (proves Step is lossless
    /// and does not suppress `Completed`).
    StepThenComplete {
        /// Object name for the step.
        object: String,
        /// Step outcome.
        outcome: StepOutcome,
    },
}

/// `stop()` script.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StopScript {
    /// Return immediately.
    Fast,
    /// Never return (abort path).
    Hang,
    /// Panic.
    Panic,
}

/// Per-id script plus completion policy.
#[derive(Debug, Clone)]
pub struct FakeScript {
    /// `start` behaviour.
    pub start: StartScript,
    /// `run` behaviour.
    pub run: RunScript,
    /// `stop` behaviour.
    pub stop: StopScript,
    /// S11 policy.
    pub completion: CompletionPolicy,
    /// Per-kind grace.
    pub cancel_grace: Duration,
}

impl Default for FakeScript {
    fn default() -> Self {
        Self {
            start: StartScript::Ok,
            run: RunScript::Hold,
            stop: StopScript::Fast,
            completion: CompletionPolicy::RunsUntilCancelled,
            cancel_grace: DEFAULT_CANCEL_GRACE,
        }
    }
}

impl FakeScript {
    /// Streaming default: start ok, hold until cancel, fast stop.
    pub fn streaming() -> Self {
        Self::default()
    }

    /// Completes after `run`.
    pub fn completes() -> Self {
        Self {
            run: RunScript::Complete,
            completion: CompletionPolicy::Completes,
            ..Self::default()
        }
    }
}

struct Inner {
    scripts: HashMap<TaskId, FakeScript>,
    default: FakeScript,
    log: Arc<Mutex<Vec<SlotLog>>>,
}

/// Builds [`FakeTask`]s from scripts keyed by [`TaskId`].
#[derive(Clone)]
pub struct FakeFactory {
    inner: Arc<Mutex<Inner>>,
}

impl FakeFactory {
    /// Empty factory with the streaming default script.
    pub fn new() -> Self {
        Self::with_log(Arc::new(Mutex::new(Vec::new())))
    }

    /// Share an external log (slot-body unit tests).
    pub fn with_log(log: Arc<Mutex<Vec<SlotLog>>>) -> Self {
        Self {
            inner: Arc::new(Mutex::new(Inner {
                scripts: HashMap::new(),
                default: FakeScript::default(),
                log,
            })),
        }
    }

    /// Override the default script for ids without a per-id entry.
    pub fn set_default(&self, script: FakeScript) {
        self.inner.lock().expect("fake factory log").default = script;
    }

    /// Set the script for one task id.
    pub fn set_script(&self, id: TaskId, script: FakeScript) {
        self.inner
            .lock()
            .expect("fake factory log")
            .scripts
            .insert(id, script);
    }

    /// Snapshot of the ordered log.
    pub fn log(&self) -> Vec<SlotLog> {
        self.inner
            .lock()
            .expect("fake factory log")
            .log
            .lock()
            .expect("fake log")
            .clone()
    }

    /// Shared log handle.
    pub fn log_handle(&self) -> Arc<Mutex<Vec<SlotLog>>> {
        Arc::clone(&self.inner.lock().expect("fake factory log").log)
    }

    fn script_for(&self, id: TaskId) -> FakeScript {
        let inner = self.inner.lock().expect("fake factory log");
        inner
            .scripts
            .get(&id)
            .cloned()
            .unwrap_or_else(|| inner.default.clone())
    }
}

impl Default for FakeFactory {
    fn default() -> Self {
        Self::new()
    }
}

impl TaskFactory for FakeFactory {
    fn build(&self, _spec: &SpecBytes, inst: &InstanceDesc) -> Result<BuiltTask, SpecError> {
        let script = self.script_for(inst.task_id);
        let log = self.log_handle();
        Ok(BuiltTask {
            cancel_grace: script.cancel_grace,
            completion: script.completion,
            task: Box::new(FakeTask {
                id: inst.task_id,
                script,
                log,
            }),
        })
    }
}

struct FakeTask {
    id: TaskId,
    script: FakeScript,
    log: Arc<Mutex<Vec<SlotLog>>>,
}

impl FakeTask {
    fn record(&self, entry: SlotLog) {
        self.log.lock().expect("fake log").push(entry);
    }
}

#[async_trait]
impl Task for FakeTask {
    async fn start(&mut self, _ctx: &TaskContext) -> Result<(), TaskError> {
        self.record(SlotLog::Start(self.id));
        match self.script.start {
            StartScript::Ok => Ok(()),
            StartScript::Err => Err(TaskError::new("fake start error")),
            StartScript::Hang => std::future::pending().await,
        }
    }

    async fn run(&mut self, ctx: &TaskContext) -> Result<(), TaskError> {
        self.record(SlotLog::Run(self.id));
        match &self.script.run {
            RunScript::Hold => {
                ctx.cancel.cancelled().await;
                Ok(())
            }
            RunScript::Complete => Ok(()),
            RunScript::Err => Err(TaskError::new("fake run error")),
            RunScript::Panic => panic!("fake run panic"),
            RunScript::Flood => {
                let blob = bytes::Bytes::from_static(b"m");
                for _ in 0..512 {
                    let _ = ctx.telemetry.try_send(crate::task::TaskTelemetry {
                        task_id: ctx.task_id,
                        scope_id: ctx.scope_id,
                        metrics: blob.clone(),
                    });
                }
                ctx.cancel.cancelled().await;
                Ok(())
            }
            RunScript::ServeThenHold => {
                ctx.serving().notify();
                ctx.serving().notify();
                ctx.cancel.cancelled().await;
                Ok(())
            }
            RunScript::ServeThenExit => {
                ctx.serving().notify();
                Ok(())
            }
            RunScript::Defer { missing } => {
                let _ = ctx.events.send(TaskEvent::Deferred {
                    task_id: ctx.task_id,
                    missing: missing.clone(),
                });
                Ok(())
            }
            RunScript::StepThenComplete { object, outcome } => {
                let _ = ctx.events.send(TaskEvent::Step {
                    task_id: ctx.task_id,
                    object: object.clone(),
                    outcome: *outcome,
                });
                Ok(())
            }
        }
    }

    async fn stop(&mut self, reason: StopReason) -> Result<StopReport, TaskError> {
        self.record(SlotLog::Stop(self.id, reason));
        match &self.script.stop {
            StopScript::Fast => Ok(StopReport::default()),
            StopScript::Hang => std::future::pending().await,
            StopScript::Panic => panic!("fake stop panic"),
        }
    }
}
