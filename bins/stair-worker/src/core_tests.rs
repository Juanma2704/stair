// SPDX-License-Identifier: Apache-2.0
use std::time::Duration;

use bytes::Bytes;
use futures::stream::{FuturesUnordered, StreamExt};
use stair_control::ids::{ScopeId, TaskId};
use stair_control::pb::worker::{
    AssignTasks, TaskIdSet, TaskInstance, TaskSpecGroup, task_progress,
    worker_control_response::Response as WireResponse,
};
use stair_control::session::ResponseSender;
use stair_rt::CancellationToken;
use tokio::sync::mpsc;

use super::*;
use crate::config::{HostConfig, TELEMETRY_CAPACITY};
use crate::fake::{FakeFactory, FakeScript, RunScript, SlotLog, StartScript, StopScript};
use crate::task::CompletionPolicy;

struct Driver {
    core: HostCore<FakeFactory>,
    events_rx: mpsc::UnboundedReceiver<TaskEvent>,
    telemetry_rx: mpsc::Receiver<TaskTelemetry>,
    resp_rx: mpsc::Receiver<pb::worker::WorkerControlResponse>,
    stopping: FuturesUnordered<StopFuture>,
}

impl Driver {
    fn new(factory: FakeFactory) -> Self {
        let (events_tx, events_rx) = mpsc::unbounded_channel();
        let (telemetry_tx, telemetry_rx) = mpsc::channel(TELEMETRY_CAPACITY);
        let (responses, resp_rx) = ResponseSender::channel(64);
        let mut core = HostCore::new(
            factory.clone(),
            HostConfig::test(),
            events_tx,
            telemetry_tx,
            CancellationToken::new(),
        );
        core.attach_stream(responses);
        Self {
            core,
            events_rx,
            telemetry_rx,
            resp_rx,
            stopping: FuturesUnordered::new(),
        }
    }

    fn disconnected(factory: FakeFactory) -> Self {
        let mut d = Self::new(factory);
        d.core.detach_stream();
        d
    }

    fn flush(&mut self) {
        self.stopping.extend(self.core.take_outbox());
    }

    async fn step(&mut self) {
        self.flush();
        tokio::select! {
            biased;
            Some(ev) = self.events_rx.recv() => self.core.on_event(ev),
            Some((id, outcome)) = self.stopping.next(), if !self.stopping.is_empty() => {
                self.core.on_stopped(id, outcome);
            }
            Some(t) = self.telemetry_rx.recv() => self.core.emit_progress(t),
            () = tokio::time::sleep(Duration::from_millis(5)) => {}
        }
        self.flush();
    }

    async fn step_until(&mut self, mut pred: impl FnMut(&mut Self) -> bool) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while !pred(self) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timeout stepping host core"
            );
            self.step().await;
        }
    }

    fn take_resps(&mut self) -> Vec<WireResponse> {
        let mut out = Vec::new();
        while let Ok(msg) = self.resp_rx.try_recv() {
            if let Some(r) = msg.response {
                out.push(r);
            }
        }
        out
    }
}

fn inst(spec_id: u32, idx: u32, config: &[u8], partitions: Vec<u32>) -> TaskInstance {
    TaskInstance {
        task_id: TaskId::new(spec_id, idx).get(),
        instance_idx: idx,
        partitions,
        org_id: "org".into(),
        config_blob: Bytes::from(config.to_vec()),
    }
}

fn assign(
    scope: u32,
    version: u64,
    spec_id: u32,
    instances: Vec<TaskInstance>,
    ack: Vec<u64>,
    desired: Option<Vec<u64>>,
) -> AssignTasks {
    AssignTasks {
        assignment_version: version,
        scope_id: scope,
        specs: vec![TaskSpecGroup {
            spec_id: u64::from(spec_id),
            spec_blob: Bytes::from_static(b"spec"),
            instances,
        }],
        task_ids_to_ack: ack,
        desired_set: desired.map(|task_ids| TaskIdSet { task_ids }),
    }
}

fn one(scope: u32, version: u64, spec_id: u32, idx: u32) -> AssignTasks {
    let id = TaskId::new(spec_id, idx).get();
    assign(
        scope,
        version,
        spec_id,
        vec![inst(spec_id, idx, b"cfg", vec![1])],
        vec![id],
        None,
    )
}

#[tokio::test]
async fn apply_starts_desired_tasks() {
    let factory = FakeFactory::new();
    let mut d = Driver::new(factory.clone());
    let a = TaskId::new(1, 0);
    let b = TaskId::new(1, 1);
    d.core.apply_sync(assign(
        1,
        1,
        1,
        vec![inst(1, 0, b"cfg", vec![]), inst(1, 1, b"cfg", vec![])],
        vec![a.get(), b.get()],
        None,
    ));
    d.step_until(|_d| {
        factory
            .log()
            .iter()
            .filter(|e| matches!(e, SlotLog::Start(_)))
            .count()
            == 2
    })
    .await;
    assert_eq!(d.core.slot_count(), 2);
    assert!(d.core.is_running(a));
    assert!(d.core.is_running(b));
}

#[tokio::test]
async fn unchanged_fingerprint_is_untouched() {
    let factory = FakeFactory::new();
    let mut d = Driver::new(factory.clone());
    d.core.apply_sync(one(1, 1, 1, 0));
    d.step_until(|_d| factory.log().iter().any(|e| matches!(e, SlotLog::Start(_))))
        .await;
    d.core.apply_sync(one(1, 2, 1, 0));
    tokio::time::sleep(Duration::from_millis(20)).await;
    d.step().await;
    assert_eq!(
        factory
            .log()
            .iter()
            .filter(|e| matches!(e, SlotLog::Start(_)))
            .count(),
        1
    );
    assert!(
        !factory
            .log()
            .iter()
            .any(|e| matches!(e, SlotLog::Stop(_, _)))
    );
}

#[tokio::test]
async fn desired_set_stops_absent_tasks() {
    let factory = FakeFactory::new();
    let mut d = Driver::new(factory.clone());
    let keep = TaskId::new(1, 0);
    let drop = TaskId::new(1, 1);
    let other = TaskId::new(2, 0);
    d.core.apply_sync(assign(
        1,
        1,
        1,
        vec![inst(1, 0, b"cfg", vec![1]), inst(1, 1, b"cfg", vec![1])],
        vec![keep.get(), drop.get()],
        None,
    ));
    d.core.apply_sync(one(2, 1, 2, 0));
    d.step_until(|d| d.core.slot_count() == 3).await;
    d.core.apply_sync(assign(
        1,
        2,
        1,
        vec![inst(1, 0, b"cfg", vec![1])],
        vec![keep.get()],
        Some(vec![keep.get()]),
    ));
    d.flush();
    assert!(d.core.is_stopping(drop));
    assert!(d.core.is_running(keep) || d.core.is_stopping(keep));
    assert!(d.core.is_running(other), "other scopes must be untouched");
}

#[tokio::test]
async fn absent_desired_set_is_additive() {
    let factory = FakeFactory::new();
    let mut d = Driver::new(factory.clone());
    d.core.apply_sync(one(1, 1, 1, 0));
    d.core.apply_sync(one(1, 2, 2, 0));
    d.step_until(|d| d.core.slot_count() == 2).await;
    assert!(d.core.is_running(TaskId::new(1, 0)));
    assert!(d.core.is_running(TaskId::new(2, 0)));
}

#[tokio::test]
async fn desired_set_cancels_pending_replacement() {
    let factory = FakeFactory::new();
    factory.set_script(
        TaskId::new(1, 0),
        FakeScript {
            stop: StopScript::Hang,
            cancel_grace: Duration::from_millis(50),
            ..FakeScript::default()
        },
    );
    let mut d = Driver::new(factory.clone());
    let id = TaskId::new(1, 0);
    d.core.apply_sync(one(1, 1, 1, 0));
    d.step_until(|_d| factory.log().iter().any(|e| matches!(e, SlotLog::Start(_))))
        .await;
    let mut replace = one(1, 2, 1, 0);
    replace.specs[0].instances[0].config_blob = Bytes::from_static(b"other");
    d.core.apply_sync(replace);
    d.flush();
    assert!(d.core.is_stopping(id));
    d.core.apply_sync(AssignTasks {
        assignment_version: 3,
        scope_id: 1,
        specs: Vec::new(),
        task_ids_to_ack: Vec::new(),
        desired_set: Some(TaskIdSet { task_ids: vec![] }),
    });
    d.step_until(|d| !d.core.is_running(id) && !d.core.is_stopping(id))
        .await;
    assert!(!d.core.is_running(id));
    assert_eq!(
        factory
            .log()
            .iter()
            .filter(|e| matches!(e, SlotLog::Start(_)))
            .count(),
        1
    );
}

#[tokio::test]
async fn contradictory_assignment_is_rejected() {
    let mut d = Driver::new(FakeFactory::new());
    let id = TaskId::new(1, 0).get();
    d.core.apply_sync(assign(
        1,
        1,
        1,
        vec![inst(1, 0, b"cfg", vec![])],
        vec![id],
        Some(vec![]),
    ));
    let resps = d.take_resps();
    assert!(
        resps
            .iter()
            .any(|r| matches!(r, WireResponse::ScopeFailure(_)))
    );
    assert_eq!(d.core.slot_count(), 0);
}

#[tokio::test]
async fn duplicate_task_id_is_rejected() {
    let mut d = Driver::new(FakeFactory::new());
    let id = TaskId::new(1, 0).get();
    let inst = inst(1, 0, b"cfg", vec![]);
    d.core.apply_sync(AssignTasks {
        assignment_version: 1,
        scope_id: 1,
        specs: vec![
            TaskSpecGroup {
                spec_id: 1,
                spec_blob: Bytes::from_static(b"a"),
                instances: vec![inst.clone()],
            },
            TaskSpecGroup {
                spec_id: 1,
                spec_blob: Bytes::from_static(b"b"),
                instances: vec![inst],
            },
        ],
        task_ids_to_ack: vec![id],
        desired_set: None,
    });
    assert!(
        d.take_resps()
            .iter()
            .any(|r| matches!(r, WireResponse::ScopeFailure(_)))
    );
    assert_eq!(d.core.slot_count(), 0);
}

#[tokio::test]
async fn unsatisfiable_ack_is_rejected() {
    let mut d = Driver::new(FakeFactory::new());
    d.core.apply_sync(AssignTasks {
        assignment_version: 1,
        scope_id: 1,
        specs: Vec::new(),
        task_ids_to_ack: vec![TaskId::new(9, 0).get()],
        desired_set: None,
    });
    assert!(
        d.take_resps()
            .iter()
            .any(|r| matches!(r, WireResponse::ScopeFailure(_)))
    );
}

#[tokio::test]
async fn spawn_not_acked_is_rejected() {
    let mut d = Driver::new(FakeFactory::new());
    d.core.apply_sync(AssignTasks {
        assignment_version: 1,
        scope_id: 1,
        specs: vec![TaskSpecGroup {
            spec_id: 1,
            spec_blob: Bytes::from_static(b"spec"),
            instances: vec![inst(1, 0, b"cfg", vec![])],
        }],
        task_ids_to_ack: Vec::new(),
        desired_set: None,
    });
    assert!(
        d.take_resps()
            .iter()
            .any(|r| matches!(r, WireResponse::ScopeFailure(_)))
    );
    assert_eq!(d.core.slot_count(), 0);
}

#[tokio::test]
async fn cross_scope_task_id_is_rejected() {
    let factory = FakeFactory::new();
    let mut d = Driver::new(factory.clone());
    d.core.apply_sync(one(1, 1, 1, 0));
    d.step_until(|d| d.core.is_running(TaskId::new(1, 0))).await;
    d.core.apply_sync(one(2, 1, 1, 0));
    assert!(
        d.take_resps()
            .iter()
            .any(|r| matches!(r, WireResponse::ScopeFailure(_)))
    );
    assert!(d.core.is_running(TaskId::new(1, 0)));
}

#[tokio::test]
async fn spec_id_out_of_range_is_rejected() {
    let mut d = Driver::new(FakeFactory::new());
    d.core.apply_sync(AssignTasks {
        assignment_version: 1,
        scope_id: 1,
        specs: vec![TaskSpecGroup {
            spec_id: u64::from(u32::MAX) + 1,
            spec_blob: Bytes::from_static(b"spec"),
            instances: Vec::new(),
        }],
        task_ids_to_ack: Vec::new(),
        desired_set: None,
    });
    assert!(
        d.take_resps()
            .iter()
            .any(|r| matches!(r, WireResponse::ScopeFailure(_)))
    );
}

#[tokio::test]
async fn rejected_apply_mutates_nothing() {
    let factory = FakeFactory::new();
    let mut d = Driver::new(factory.clone());
    d.core.apply_sync(one(1, 1, 1, 0));
    d.step_until(|d| d.core.slot_count() == 1).await;
    let before = d.core.slot_count();
    d.core.apply_sync(AssignTasks {
        assignment_version: 2,
        scope_id: 1,
        specs: vec![TaskSpecGroup {
            spec_id: 2,
            spec_blob: Bytes::from_static(b"spec"),
            instances: vec![inst(2, 0, b"cfg", vec![])],
        }],
        task_ids_to_ack: Vec::new(),
        desired_set: None,
    });
    assert_eq!(d.core.slot_count(), before);
    assert!(d.core.is_running(TaskId::new(1, 0)));
}

#[tokio::test]
async fn drop_scope_clears_fence_and_pending_acks() {
    let factory = FakeFactory::new();
    factory.set_default(FakeScript {
        start: StartScript::Hang,
        ..FakeScript::default()
    });
    let mut d = Driver::new(factory);
    d.core.apply_sync(one(1, 5, 1, 0));
    assert!(d.core.has_pending_ack(ScopeId::new(1)));
    d.core.drop_scope_sync(ScopeId::new(1));
    assert!(!d.core.has_pending_ack(ScopeId::new(1)));
    d.core.apply_sync(one(1, 1, 1, 0));
    assert!(d.core.has_pending_ack(ScopeId::new(1)) || d.core.slot_count() > 0);
}

#[tokio::test]
async fn ack_only_after_all_starts_ok() {
    let factory = FakeFactory::new();
    let mut d = Driver::new(factory);
    let a = TaskId::new(1, 0);
    let b = TaskId::new(1, 1);
    d.core.apply_sync(assign(
        1,
        7,
        1,
        vec![inst(1, 0, b"cfg", vec![]), inst(1, 1, b"cfg", vec![])],
        vec![a.get(), b.get()],
        None,
    ));
    assert!(
        d.take_resps()
            .iter()
            .all(|r| !matches!(r, WireResponse::AssignmentAck(_))),
        "ack is withheld until every start() returns Ok"
    );
    let mut ack = None;
    d.step_until(|d| {
        while let Ok(msg) = d.resp_rx.try_recv() {
            if let Some(WireResponse::AssignmentAck(a)) = msg.response {
                ack = Some(a);
                return true;
            }
        }
        false
    })
    .await;
    let ack = ack.expect("ack");
    assert_eq!(ack.assignment_version, 7);
    assert_eq!(ack.scope_id, 1);
    assert_eq!(ack.task_ids, vec![a.get(), b.get()]);
}

#[tokio::test]
async fn ack_carries_version_scope_and_ids() {
    let mut d = Driver::new(FakeFactory::new());
    let id = TaskId::new(1, 0).get();
    d.core.apply_sync(one(3, 9, 1, 0));
    let mut ack = None;
    d.step_until(|d| {
        while let Ok(msg) = d.resp_rx.try_recv() {
            if let Some(WireResponse::AssignmentAck(a)) = msg.response {
                ack = Some(a);
                return true;
            }
        }
        false
    })
    .await;
    let ack = ack.expect("ack");
    assert_eq!(ack.assignment_version, 9);
    assert_eq!(ack.scope_id, 3);
    assert_eq!(ack.task_ids, vec![id]);
}

#[tokio::test]
async fn removal_only_assign_acks_while_stops_drain() {
    let factory = FakeFactory::new();
    factory.set_default(FakeScript {
        stop: StopScript::Hang,
        cancel_grace: Duration::from_secs(30),
        ..FakeScript::default()
    });
    let mut d = Driver::new(factory.clone());
    d.core.apply_sync(one(1, 1, 1, 0));
    d.step_until(|d| d.core.is_running(TaskId::new(1, 0))).await;
    let _ = d.take_resps();
    d.core.apply_sync(AssignTasks {
        assignment_version: 2,
        scope_id: 1,
        specs: Vec::new(),
        task_ids_to_ack: Vec::new(),
        desired_set: Some(TaskIdSet { task_ids: vec![] }),
    });
    let resps = d.take_resps();
    assert!(
        resps
            .iter()
            .any(|r| matches!(r, WireResponse::AssignmentAck(a) if a.task_ids.is_empty())),
        "S5: empty ack set acks immediately: {resps:?}"
    );
    assert!(d.core.is_stopping(TaskId::new(1, 0)));
}

#[tokio::test]
async fn start_err_reports_failure_and_abandons_ack() {
    let factory = FakeFactory::new();
    factory.set_script(
        TaskId::new(1, 0),
        FakeScript {
            start: StartScript::Err,
            ..FakeScript::default()
        },
    );
    let mut d = Driver::new(factory);
    d.core.apply_sync(one(1, 1, 1, 0));
    d.step_until(|d| {
        d.resp_rx
            .try_recv()
            .ok()
            .and_then(|m| m.response)
            .is_some_and(|r| matches!(r, WireResponse::ScopeFailure(_)))
    })
    .await;
    assert!(!d.core.has_pending_ack(ScopeId::new(1)));
}

#[tokio::test]
async fn superseding_version_abandons_older_ack() {
    let factory = FakeFactory::new();
    factory.set_default(FakeScript {
        start: StartScript::Hang,
        ..FakeScript::default()
    });
    let mut d = Driver::new(factory);
    d.core.apply_sync(one(1, 1, 1, 0));
    assert!(d.core.waiting_contains(ScopeId::new(1), TaskId::new(1, 0)));
    d.core.apply_sync(one(1, 2, 2, 0));
    assert!(!d.core.waiting_contains(ScopeId::new(1), TaskId::new(1, 0)));
}

#[tokio::test]
async fn unexpected_exit_on_streaming_kind_is_failure() {
    let factory = FakeFactory::new();
    factory.set_script(
        TaskId::new(1, 0),
        FakeScript {
            run: RunScript::Complete,
            completion: CompletionPolicy::RunsUntilCancelled,
            ..FakeScript::default()
        },
    );
    let mut d = Driver::new(factory);
    d.core.apply_sync(one(1, 1, 1, 0));
    d.step_until(|d| {
        while let Ok(msg) = d.resp_rx.try_recv() {
            if matches!(msg.response, Some(WireResponse::ScopeFailure(_))) {
                return true;
            }
        }
        false
    })
    .await;
}

#[tokio::test]
async fn completed_task_reports_progress_and_reaps_promptly() {
    let factory = FakeFactory::new();
    factory.set_script(TaskId::new(1, 0), FakeScript::completes());
    let mut d = Driver::new(factory);
    d.core.apply_sync(one(1, 1, 1, 0));
    d.step_until(|d| {
        while let Ok(msg) = d.resp_rx.try_recv() {
            if let Some(WireResponse::Progress(p)) = msg.response
                && matches!(p.progress, Some(task_progress::Progress::Completed(_)))
            {
                return true;
            }
        }
        false
    })
    .await;
    // Defect fix: Completed must reap via the slot's own grace, never a
    // forced zero-grace race that can misreport a clean exit as
    // CancelTimeout.
    d.step_until(|d| d.core.slot_count() == 0).await;
    assert!(
        !d.take_resps().iter().any(
            |r| matches!(r, WireResponse::ScopeFailure(f) if f.error.contains("cancel timeout"))
        ),
        "a completed task must never be reported as a cancel timeout"
    );
}

#[tokio::test]
async fn completed_may_precede_ack() {
    let factory = FakeFactory::new();
    factory.set_script(TaskId::new(1, 0), FakeScript::completes());
    factory.set_script(
        TaskId::new(1, 1),
        FakeScript {
            start: StartScript::Hang,
            ..FakeScript::default()
        },
    );
    let mut d = Driver::new(factory);
    let a = TaskId::new(1, 0).get();
    let b = TaskId::new(1, 1).get();
    d.core.apply_sync(assign(
        1,
        1,
        1,
        vec![inst(1, 0, b"cfg", vec![]), inst(1, 1, b"cfg", vec![])],
        vec![a, b],
        None,
    ));
    let mut saw_completed = false;
    let mut saw_ack = false;
    d.step_until(|d| {
        while let Ok(msg) = d.resp_rx.try_recv() {
            match msg.response {
                Some(WireResponse::Progress(p))
                    if matches!(p.progress, Some(task_progress::Progress::Completed(_))) =>
                {
                    assert!(!saw_ack, "S6: Completed may precede ack");
                    saw_completed = true;
                }
                Some(WireResponse::AssignmentAck(_)) => saw_ack = true,
                _ => {}
            }
        }
        saw_completed
    })
    .await;
    assert!(saw_completed);
    assert!(!saw_ack);
}

#[tokio::test]
async fn progress_flood_drops_not_blocks() {
    let factory = FakeFactory::new();
    factory.set_script(
        TaskId::new(1, 0),
        FakeScript {
            run: RunScript::Flood,
            ..FakeScript::default()
        },
    );
    let mut d = Driver::new(factory);
    d.core.apply_sync(one(1, 1, 1, 0));
    d.step_until(|d| d.core.is_running(TaskId::new(1, 0))).await;
    d.core.apply_sync(one(2, 1, 2, 0));
    d.step_until(|d| d.core.is_running(TaskId::new(2, 0))).await;
}

#[tokio::test]
async fn emit_while_disconnected_is_noop() {
    let factory = FakeFactory::new();
    factory.set_script(
        TaskId::new(1, 0),
        FakeScript {
            start: StartScript::Err,
            ..FakeScript::default()
        },
    );
    let mut d = Driver::disconnected(factory);
    d.core.apply_sync(one(1, 1, 1, 0));
    d.step_until(|d| !d.core.has_pending_ack(ScopeId::new(1)) || d.core.slot_count() == 0)
        .await;
    assert!(d.take_resps().is_empty());
}

#[tokio::test]
async fn panic_is_scoped_and_stop_is_not_called() {
    let factory = FakeFactory::new();
    factory.set_script(
        TaskId::new(1, 0),
        FakeScript {
            run: RunScript::Panic,
            ..FakeScript::default()
        },
    );
    let mut d = Driver::new(factory.clone());
    d.core.apply_sync(one(1, 1, 1, 0));
    d.core.apply_sync(one(2, 1, 2, 0));
    d.step_until(|d| {
        while let Ok(msg) = d.resp_rx.try_recv() {
            if matches!(msg.response, Some(WireResponse::ScopeFailure(_))) {
                return true;
            }
        }
        false
    })
    .await;
    d.step_until(|d| d.core.is_running(TaskId::new(2, 0))).await;
    assert!(
        !factory
            .log()
            .iter()
            .any(|e| matches!(e, SlotLog::Stop(id, _) if *id == TaskId::new(1, 0))),
        "S4: panicked task must not call stop"
    );
}

#[tokio::test]
async fn deferred_round_trips_lossless() {
    let factory = FakeFactory::new();
    factory.set_script(
        TaskId::new(1, 0),
        FakeScript {
            run: RunScript::Defer {
                missing: vec!["mv_missing".to_string()],
            },
            completion: CompletionPolicy::Completes,
            ..FakeScript::default()
        },
    );
    let mut d = Driver::new(factory);
    d.core.apply_sync(one(1, 1, 1, 0));

    let mut deferred_missing: Option<Vec<String>> = None;
    d.step_until(|d| {
        while let Ok(msg) = d.resp_rx.try_recv() {
            if let Some(WireResponse::Progress(p)) = msg.response
                && let Some(task_progress::Progress::Deferred(def)) = p.progress
            {
                deferred_missing = Some(def.missing);
                return true;
            }
        }
        false
    })
    .await;

    assert_eq!(
        deferred_missing.as_deref(),
        Some(vec!["mv_missing".to_string()].as_slice()),
        "Deferred missing names must round-trip losslessly"
    );
}

#[tokio::test]
async fn completes_and_deferred_emits_no_completed() {
    let factory = FakeFactory::new();
    factory.set_script(
        TaskId::new(1, 0),
        FakeScript {
            run: RunScript::Defer {
                missing: vec!["mv1".to_string()],
            },
            completion: CompletionPolicy::Completes,
            ..FakeScript::default()
        },
    );
    let mut d = Driver::new(factory);
    d.core.apply_sync(one(1, 1, 1, 0));

    d.step_until(|d| d.core.slot_count() == 0).await;

    let resps = d.take_resps();
    assert!(
        !resps.iter().any(|r| matches!(
            r,
            WireResponse::Progress(p)
                if matches!(p.progress, Some(task_progress::Progress::Completed(_)))
        )),
        "Deferred must suppress Completed"
    );
    assert!(
        !resps
            .iter()
            .any(|r| matches!(r, WireResponse::ScopeFailure(_))),
        "Deferred run must not emit ScopeFailure"
    );
    assert_eq!(
        d.core.slot_count(),
        0,
        "slot must be reaped after Deferred run"
    );
}

#[tokio::test]
async fn step_then_complete_emits_both() {
    use crate::task::StepOutcome;

    let factory = FakeFactory::new();
    factory.set_script(
        TaskId::new(1, 0),
        FakeScript {
            run: RunScript::StepThenComplete {
                object: "my_table".to_string(),
                outcome: StepOutcome::Created,
            },
            completion: CompletionPolicy::Completes,
            ..FakeScript::default()
        },
    );
    let mut d = Driver::new(factory);
    d.core.apply_sync(one(1, 1, 1, 0));

    d.step_until(|d| d.core.slot_count() == 0).await;

    let resps = d.take_resps();
    assert!(
        resps.iter().any(|r| matches!(
            r,
            WireResponse::Progress(p)
                if matches!(p.progress, Some(task_progress::Progress::Step(_)))
        )),
        "Step must appear in responses"
    );
    assert!(
        resps.iter().any(|r| matches!(
            r,
            WireResponse::Progress(p)
                if matches!(p.progress, Some(task_progress::Progress::Completed(_)))
        )),
        "Completed must appear after Step (Step does not suppress Completed)"
    );
}

/// W5: `TaskStopped` sends an empty mark and it still means consume (P2.15 D3).
#[test]
fn wire_failure_copies_structured_fields() {
    use crate::task::RetryHint;
    use stair_control::ids::ScopeId;
    use stair_control::pb;

    let err = TaskError::ddl("my_mv", "42P01", "relation not found", RetryHint::Permanent);
    let resp = wire::failure(ScopeId::new(1), Some(42), &err);

    let WireResponse::ScopeFailure(f) = resp else {
        panic!("expected ScopeFailure");
    };
    assert_eq!(f.scope_id, 1);
    assert_eq!(f.task_id, Some(42));
    assert_eq!(f.object_name, "my_mv");
    assert_eq!(f.sqlstate, "42P01");
    assert_eq!(f.redacted_message, "relation not found");
    assert_eq!(
        f.error, "relation not found",
        "DDL error must equal redacted_message"
    );
    assert_eq!(
        f.retry_hint,
        pb::worker::RetryHint::Permanent as i32,
        "Permanent retry hint must map to proto PERMANENT"
    );
    assert!(!err.stops_task());
}

#[test]
fn wire_failure_retryable_maps_correctly() {
    use crate::task::RetryHint;
    use stair_control::ids::ScopeId;
    use stair_control::pb;

    let err = TaskError::ddl("obj", "08006", "connection failed", RetryHint::Retryable);
    let resp = wire::failure(ScopeId::new(2), None, &err);

    let WireResponse::ScopeFailure(f) = resp else {
        panic!("expected ScopeFailure");
    };
    assert_eq!(f.retry_hint, pb::worker::RetryHint::Retryable as i32);
    assert!(!err.stops_task());
}

#[test]
fn wire_failure_host_originated_has_empty_ddl_fields() {
    use stair_control::ids::ScopeId;
    use stair_control::pb;

    let err = TaskError::new("cancel timeout");
    let resp = wire::failure(ScopeId::new(1), Some(1), &err);

    let WireResponse::ScopeFailure(f) = resp else {
        panic!("expected ScopeFailure");
    };
    assert_eq!(f.error, "cancel timeout");
    assert!(f.object_name.is_empty());
    assert!(f.sqlstate.is_empty());
    assert!(f.redacted_message.is_empty());
    assert_eq!(f.retry_hint, pb::worker::RetryHint::Permanent as i32);
    assert!(!err.stops_task());
}

#[test]
fn scope_failure_stop_is_retryable_and_wire_fenced_stays_empty() {
    use stair_control::ids::ScopeId;
    use stair_control::pb;

    use crate::task::RetryHint;

    let err = TaskError::stop("lock timeout", RetryHint::Retryable);
    assert!(err.stops_task());
    assert_eq!(err.to_string(), "lock timeout");
    let WireResponse::ScopeFailure(f) = wire::failure(ScopeId::new(4), None, &err) else {
        panic!("expected ScopeFailure");
    };
    assert_eq!(f.retry_hint, pb::worker::RetryHint::Retryable as i32);
    assert_eq!(f.error, "lock timeout");
}

#[tokio::test]
async fn task_stopped_emits_on_join_not_before() {
    let factory = FakeFactory::new();
    let id = TaskId::new(1, 0);
    let mut d = Driver::new(factory.clone());
    d.core.apply_sync(one(1, 1, 1, 0));
    d.step_until(|d| d.core.is_running(id)).await;
    let _ = d.take_resps();
    d.core.apply_sync(AssignTasks {
        assignment_version: 2,
        scope_id: 1,
        specs: Vec::new(),
        task_ids_to_ack: Vec::new(),
        desired_set: Some(TaskIdSet { task_ids: vec![] }),
    });
    d.flush();
    assert!(d.core.is_stopping(id));
    assert!(
        !d.take_resps()
            .iter()
            .any(|r| matches!(r, WireResponse::TaskStopped(_))),
        "TaskStopped must not emit before join"
    );
    d.step_until(|d| d.core.slot_count() == 0).await;
    assert!(
        d.take_resps()
            .iter()
            .any(|r| matches!(r, WireResponse::TaskStopped(s) if s.task_id == id.get())),
        "TaskStopped must emit on join"
    );
}

#[tokio::test]
async fn panic_path_emits_no_task_stopped() {
    let factory = FakeFactory::new();
    factory.set_script(
        TaskId::new(1, 0),
        FakeScript {
            run: RunScript::Panic,
            ..FakeScript::default()
        },
    );
    let mut d = Driver::new(factory);
    d.core.apply_sync(one(1, 1, 1, 0));
    d.step_until(|d| d.core.slot_count() == 0).await;
    assert!(
        !d.take_resps()
            .iter()
            .any(|r| matches!(r, WireResponse::TaskStopped(_))),
        "H10 panic must not emit TaskStopped"
    );
}

#[tokio::test]
async fn stop_panic_emits_no_task_stopped() {
    let factory = FakeFactory::new();
    factory.set_script(
        TaskId::new(1, 0),
        FakeScript {
            run: RunScript::Complete,
            stop: StopScript::Panic,
            completion: CompletionPolicy::Completes,
            ..FakeScript::default()
        },
    );
    let mut d = Driver::new(factory);
    d.core.apply_sync(one(1, 1, 1, 0));
    d.step_until(|d| d.core.slot_count() == 0).await;
    assert!(
        !d.take_resps()
            .iter()
            .any(|r| matches!(r, WireResponse::TaskStopped(_))),
        "stop panic must not emit TaskStopped"
    );
}

#[tokio::test]
async fn provision_shaped_task_stops_with_task_stopped() {
    let factory = FakeFactory::new();
    factory.set_script(TaskId::new(1, 0), FakeScript::completes());
    let mut d = Driver::new(factory);
    let id = TaskId::new(1, 0).get();
    d.core.apply_sync(assign(
        1,
        1,
        1,
        vec![inst(1, 0, b"cfg", vec![])],
        vec![id],
        None,
    ));
    d.step_until(|d| d.core.slot_count() == 0).await;
    let resps = d.take_resps();
    assert!(resps.iter().any(|r| matches!(
        r,
        WireResponse::AssignmentAck(a) if a.task_ids == vec![id]
    )));
    assert!(resps.iter().any(|r| {
        matches!(
            r,
            WireResponse::TaskStopped(s) if s.task_id == id
        )
    }));
}

// ---- P12.41 serving ----

fn serving_frames(frames: &[WireResponse]) -> usize {
    frames
        .iter()
        .filter(|r| {
            matches!(r, WireResponse::Progress(p)
                if matches!(p.progress, Some(task_progress::Progress::Serving(_))))
        })
        .count()
}

fn serving_script(run: RunScript, completion: CompletionPolicy) -> FakeScript {
    FakeScript {
        run,
        completion,
        ..FakeScript::default()
    }
}

/// Step the host until `pred` holds over every frame seen so far, and return them.
async fn frames_until(
    d: &mut Driver,
    mut pred: impl FnMut(&[WireResponse]) -> bool,
) -> Vec<WireResponse> {
    let mut seen = Vec::new();
    d.step_until(|d| {
        seen.extend(d.take_resps());
        pred(&seen)
    })
    .await;
    seen
}

#[tokio::test]
async fn serving_relayed_once() {
    let factory = FakeFactory::new();
    factory.set_script(
        TaskId::new(1, 0),
        serving_script(
            RunScript::ServeThenHold,
            CompletionPolicy::RunsUntilCancelled,
        ),
    );
    let mut d = Driver::new(factory);
    d.core.apply_sync(one(1, 1, 1, 0));
    let mut seen = frames_until(&mut d, |frames| serving_frames(frames) >= 1).await;
    for _ in 0..10 {
        d.step().await;
    }
    seen.extend(d.take_resps());
    assert_eq!(serving_frames(&seen), 1, "two notifies, one frame");
    let frame = seen
        .iter()
        .find_map(|r| match r {
            WireResponse::Progress(p)
                if matches!(p.progress, Some(task_progress::Progress::Serving(_))) =>
            {
                Some(p.clone())
            }
            _ => None,
        })
        .expect("a serving frame");
    assert_eq!(frame.task_id, TaskId::new(1, 0).get());
    assert_eq!(frame.scope_id, 1);
}

#[tokio::test]
async fn serving_ignored_when_stopping() {
    let mut d = Driver::new(FakeFactory::new());
    d.core.apply_sync(one(1, 1, 1, 0));
    d.step_until(|d| d.core.slot_count() == 1).await;
    d.take_resps();
    let id = TaskId::new(1, 0);
    d.core
        .apply_sync(assign(1, 2, 1, Vec::new(), Vec::new(), Some(Vec::new())));

    d.core.on_event(TaskEvent::Serving { task_id: id });
    d.core.on_event(TaskEvent::Serving {
        task_id: TaskId::new(9, 9),
    });

    assert_eq!(serving_frames(&d.take_resps()), 0);
}

#[tokio::test]
async fn serving_does_not_change_completion() {
    let factory = FakeFactory::new();
    factory.set_script(
        TaskId::new(1, 0),
        serving_script(RunScript::ServeThenExit, CompletionPolicy::Completes),
    );
    factory.set_script(
        TaskId::new(2, 0),
        serving_script(
            RunScript::ServeThenExit,
            CompletionPolicy::RunsUntilCancelled,
        ),
    );
    let mut d = Driver::new(factory);
    d.core.apply_sync(one(1, 1, 1, 0));
    let seen = frames_until(&mut d, |frames| {
        frames.iter().any(|r| {
            matches!(r, WireResponse::Progress(p)
                if matches!(p.progress, Some(task_progress::Progress::Completed(_))))
        })
    })
    .await;
    assert_eq!(serving_frames(&seen), 1, "it served, then completed");

    d.core.apply_sync(one(2, 1, 2, 0));
    let seen = frames_until(&mut d, |frames| {
        frames
            .iter()
            .any(|r| matches!(r, WireResponse::ScopeFailure(_)))
    })
    .await;
    assert!(
        !seen.iter().any(|r| matches!(r, WireResponse::Progress(p)
            if matches!(p.progress, Some(task_progress::Progress::Completed(_))))),
        "a streaming task that exits is a failure, not a completion"
    );
}

#[tokio::test]
async fn serving_reapply_keeps_running_slot() {
    let factory = FakeFactory::new();
    let (live, dead) = (TaskId::new(1, 0), TaskId::new(1, 1));
    factory.set_script(
        dead,
        serving_script(RunScript::Err, CompletionPolicy::RunsUntilCancelled),
    );
    let mut d = Driver::new(factory.clone());
    let both = |version| {
        assign(
            1,
            version,
            1,
            vec![inst(1, 0, b"cfg", vec![]), inst(1, 1, b"cfg", vec![])],
            vec![live.get(), dead.get()],
            None,
        )
    };
    d.core.apply_sync(both(1));
    frames_until(&mut d, |frames| {
        frames
            .iter()
            .any(|r| matches!(r, WireResponse::ScopeFailure(_)))
    })
    .await;
    d.step_until(|d| d.core.slot_count() == 1).await;

    factory.set_script(dead, FakeScript::default());
    d.core.apply_sync(both(2));
    d.step_until(|d| d.core.slot_count() == 2).await;

    let starts = |id| {
        factory
            .log()
            .iter()
            .filter(|entry| **entry == SlotLog::Start(id))
            .count()
    };
    d.step_until(|_| starts(dead) == 2).await;
    assert_eq!(starts(live), 1, "the running slot is not respawned");
    assert_eq!(starts(dead), 2, "the dead one is");
}
