// SPDX-License-Identifier: Apache-2.0
//! §13 stops / reset / streams matrix over the P1.1 duplex transport.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;

use bytes::Bytes;
use stair_control::ids::TaskId;
use stair_control::open_control_stream_over_channel;
use stair_control::pb::worker::stair_worker_server::StairWorkerServer;
use stair_control::pb::worker::worker_control_request::Request as WireRequest;
use stair_control::pb::worker::worker_control_response::Response as WireResponse;
use stair_control::pb::worker::{
    AssignTasks, DropScope, Init, ResetScope, TaskIdSet, TaskInstance, TaskSpecGroup,
    WorkerControlRequest,
};
use stair_control::testing::{DEFAULT_MAX_DECODING_MESSAGE_SIZE, duplex_channel};
use stair_control::{ConnectError, ControlStreamResponses, ControlStreamSender};
use stair_rt::CancellationToken;
use stair_worker::fake::{FakeFactory, FakeScript, SlotLog, StopScript};
use stair_worker::{
    BuiltTask, CompletionPolicy, HostConfig, InstanceDesc, SpecBytes, SpecError,
    StairWorkerService, StopReason, StopReport, Task, TaskContext, TaskError, TaskFactory,
    TaskHost,
};
use tokio::time::timeout;

fn init(term: &str) -> Init {
    Init {
        term_id: term.to_owned(),
        worker_id: 1,
        config_epoch: 0,
        term_seq: 0,
    }
}

fn inst(spec_id: u32, idx: u32, config: &[u8]) -> TaskInstance {
    TaskInstance {
        task_id: TaskId::new(spec_id, idx).get(),
        instance_idx: idx,
        partitions: vec![1],
        org_id: "org".into(),
        config_blob: Bytes::from(config.to_vec()),
    }
}

fn one(scope: u32, version: u64, spec_id: u32, idx: u32) -> AssignTasks {
    let id = TaskId::new(spec_id, idx).get();
    AssignTasks {
        assignment_version: version,
        scope_id: scope,
        specs: vec![TaskSpecGroup {
            spec_id: u64::from(spec_id),
            spec_blob: Bytes::from_static(b"spec"),
            instances: vec![inst(spec_id, idx, b"cfg")],
        }],
        task_ids_to_ack: vec![id],
        desired_set: None,
    }
}

fn wrap(req: WireRequest) -> WorkerControlRequest {
    WorkerControlRequest { request: Some(req) }
}

struct LiveHost {
    service: StairWorkerService,
    root: CancellationToken,
    done: tokio::task::JoinHandle<()>,
}

impl LiveHost {
    fn start(factory: FakeFactory, cfg: HostConfig) -> Self {
        let root = CancellationToken::new();
        let (host, _ops, service) = TaskHost::boot(factory, cfg, root.clone());
        let done = tokio::spawn(host.run());
        Self {
            service,
            root,
            done,
        }
    }

    async fn try_connect(
        &self,
        term: &str,
    ) -> Result<
        (
            ControlStreamSender,
            ControlStreamResponses,
            stair_control::pb::worker::InitAck,
        ),
        ConnectError,
    > {
        let channel = duplex_channel(StairWorkerServer::new(self.service.clone()))
            .await
            .expect("duplex");
        open_control_stream_over_channel(channel, DEFAULT_MAX_DECODING_MESSAGE_SIZE, init(term))
            .await
    }

    async fn connect(
        &self,
        term: &str,
    ) -> (
        ControlStreamSender,
        ControlStreamResponses,
        stair_control::pb::worker::InitAck,
    ) {
        self.try_connect(term).await.expect("handshake")
    }
}

async fn next_resp(rx: &mut ControlStreamResponses) -> WireResponse {
    rx.next_response()
        .await
        .expect("response")
        .response
        .expect("oneof")
}

#[tokio::test]
async fn stale_version_dropped_not_acked() {
    let host = LiveHost::start(FakeFactory::new(), HostConfig::test());
    let (tx, mut rx, _) = host.connect("t1").await;
    tx.send(wrap(WireRequest::AssignTasks(one(1, 5, 1, 0))))
        .unwrap();
    let mut saw_ack = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < deadline {
        if let Ok(resp) = timeout(Duration::from_millis(50), next_resp(&mut rx)).await
            && matches!(resp, WireResponse::AssignmentAck(a) if a.assignment_version == 5)
        {
            saw_ack = true;
            break;
        }
    }
    assert!(saw_ack);
    tx.send(wrap(WireRequest::AssignTasks(one(1, 5, 1, 0))))
        .unwrap();
    tx.send(wrap(WireRequest::AssignTasks(one(1, 3, 1, 0))))
        .unwrap();
    let extra = timeout(Duration::from_millis(150), next_resp(&mut rx)).await;
    if let Ok(WireResponse::AssignmentAck(a)) = extra {
        panic!("stale/equal version must not ack, got {a:?}");
    }
}

#[tokio::test]
async fn drop_scope_clears_fence_and_pending_acks() {
    let host = LiveHost::start(FakeFactory::new(), HostConfig::test());
    let (tx, mut rx, _) = host.connect("t1").await;
    tx.send(wrap(WireRequest::AssignTasks(one(1, 5, 1, 0))))
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < deadline {
        if let Ok(WireResponse::AssignmentAck(_)) =
            timeout(Duration::from_millis(50), next_resp(&mut rx)).await
        {
            break;
        }
    }
    tx.send(wrap(WireRequest::DropScope(DropScope { scope_id: 1 })))
        .unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    tx.send(wrap(WireRequest::AssignTasks(one(1, 1, 1, 0))))
        .unwrap();
    let mut saw = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < deadline {
        if let Ok(WireResponse::AssignmentAck(a)) =
            timeout(Duration::from_millis(50), next_resp(&mut rx)).await
            && a.assignment_version == 1
        {
            saw = true;
            break;
        }
    }
    assert!(saw, "v1 must apply after DropScope clears the fence");
}

#[tokio::test]
async fn replace_is_stop_then_start() {
    let factory = FakeFactory::new();
    let host = LiveHost::start(factory.clone(), HostConfig::test());
    let (tx, mut rx, _) = host.connect("t1").await;
    tx.send(wrap(WireRequest::AssignTasks(one(1, 1, 1, 0))))
        .unwrap();
    wait_ack(&mut rx, 1).await;
    let mut replace = one(1, 2, 1, 0);
    replace.specs[0].instances[0].config_blob = Bytes::from_static(b"other");
    tx.send(wrap(WireRequest::AssignTasks(replace))).unwrap();
    wait_ack(&mut rx, 2).await;
    let log = factory.log();
    let starts: Vec<_> = log
        .iter()
        .enumerate()
        .filter(|(_, e)| matches!(e, SlotLog::Start(_)))
        .map(|(i, _)| i)
        .collect();
    let stops: Vec<_> = log
        .iter()
        .enumerate()
        .filter(|(_, e)| matches!(e, SlotLog::Stop(_, _)))
        .map(|(i, _)| i)
        .collect();
    assert!(starts.len() >= 2);
    assert!(!stops.is_empty());
    assert!(
        stops[0] < starts[1],
        "old stop must complete before new start: {log:?}"
    );
}

#[tokio::test]
async fn slow_stop_does_not_block_apply() {
    let factory = FakeFactory::new();
    factory.set_script(
        TaskId::new(1, 0),
        FakeScript {
            stop: StopScript::Hang,
            cancel_grace: Duration::from_secs(30),
            ..FakeScript::default()
        },
    );
    let host = LiveHost::start(factory, HostConfig::test());
    let (tx, mut rx, _) = host.connect("t1").await;
    tx.send(wrap(WireRequest::AssignTasks(one(1, 1, 1, 0))))
        .unwrap();
    wait_ack(&mut rx, 1).await;
    tx.send(wrap(WireRequest::AssignTasks(AssignTasks {
        assignment_version: 2,
        scope_id: 1,
        specs: Vec::new(),
        task_ids_to_ack: Vec::new(),
        desired_set: Some(TaskIdSet { task_ids: vec![] }),
    })))
    .unwrap();
    wait_ack(&mut rx, 2).await;
    let start = tokio::time::Instant::now();
    tx.send(wrap(WireRequest::AssignTasks(one(2, 1, 2, 0))))
        .unwrap();
    wait_ack(&mut rx, 1).await;
    assert!(
        start.elapsed() < Duration::from_millis(500),
        "scope B apply must not wait on scope A stop"
    );
}

#[tokio::test]
async fn cancel_timeout_aborts_and_reports() {
    tokio::time::pause();
    let factory = FakeFactory::new();
    factory.set_script(
        TaskId::new(1, 0),
        FakeScript {
            stop: StopScript::Hang,
            cancel_grace: Duration::from_millis(50),
            ..FakeScript::default()
        },
    );
    let host = LiveHost::start(factory, HostConfig::test());
    let (tx, mut rx, _) = host.connect("t1").await;
    tx.send(wrap(WireRequest::AssignTasks(one(1, 1, 1, 0))))
        .unwrap();
    wait_ack(&mut rx, 1).await;
    tx.send(wrap(WireRequest::AssignTasks(AssignTasks {
        assignment_version: 2,
        scope_id: 1,
        specs: Vec::new(),
        task_ids_to_ack: Vec::new(),
        desired_set: Some(TaskIdSet { task_ids: vec![] }),
    })))
    .unwrap();
    let mut saw = false;
    for _ in 0..40 {
        tokio::time::advance(Duration::from_millis(10)).await;
        if let Ok(WireResponse::ScopeFailure(f)) =
            timeout(Duration::from_millis(1), next_resp(&mut rx)).await
            && f.error.contains("cancel timeout")
        {
            saw = true;
            break;
        }
    }
    assert!(saw);
}

#[tokio::test]
async fn reset_scope_acks_after_drain() {
    let factory = FakeFactory::new();
    let host = LiveHost::start(factory, HostConfig::test());
    let (tx, mut rx, _) = host.connect("t1").await;
    tx.send(wrap(WireRequest::AssignTasks(one(1, 1, 1, 0))))
        .unwrap();
    wait_ack(&mut rx, 1).await;
    tx.send(wrap(WireRequest::ResetScope(ResetScope { scope_id: 1 })))
        .unwrap();
    let mut saw = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < deadline {
        if let Ok(WireResponse::ScopeResetAck(a)) =
            timeout(Duration::from_millis(50), next_resp(&mut rx)).await
        {
            assert_eq!(a.scope_id, 1);
            saw = true;
            break;
        }
    }
    assert!(saw);
}

#[tokio::test]
async fn stream_drop_does_not_leak_tasks() {
    let factory = FakeFactory::new();
    let host = LiveHost::start(factory.clone(), HostConfig::test());
    let (tx, mut rx, _) = host.connect("t1").await;
    tx.send(wrap(WireRequest::AssignTasks(one(1, 1, 1, 0))))
        .unwrap();
    wait_ack(&mut rx, 1).await;
    drop(tx);
    drop(rx);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let starts_before = factory
        .log()
        .iter()
        .filter(|e| matches!(e, SlotLog::Start(_)))
        .count();
    assert_eq!(starts_before, 1);
    let (_tx2, _rx2, _) = host.connect("t2").await;
    let stops = factory
        .log()
        .iter()
        .filter(|e| matches!(e, SlotLog::Stop(_, _)))
        .count();
    assert!(
        stops >= 1,
        "next Init must join running tasks before InitAck"
    );
}

#[tokio::test]
async fn reconnect_with_same_term_resets_and_acks() {
    let host = LiveHost::start(FakeFactory::new(), HostConfig::test());
    let (tx, rx, _) = host.connect("same").await;
    drop(tx);
    drop(rx);
    let (tx, mut rx, _) = host.connect("same").await;
    tx.send(wrap(WireRequest::AssignTasks(one(1, 1, 1, 0))))
        .unwrap();
    wait_ack(&mut rx, 1).await;
}

#[tokio::test]
async fn reassign_same_version_after_reset_applies() {
    let host = LiveHost::start(FakeFactory::new(), HostConfig::test());
    let (tx, mut rx, _) = host.connect("t1").await;
    tx.send(wrap(WireRequest::AssignTasks(one(1, 4, 1, 0))))
        .unwrap();
    wait_ack(&mut rx, 4).await;
    drop(tx);
    drop(rx);
    let (tx, mut rx, _) = host.connect("t2").await;
    tx.send(wrap(WireRequest::AssignTasks(one(1, 4, 1, 0))))
        .unwrap();
    wait_ack(&mut rx, 4).await;
}

#[tokio::test]
async fn reset_is_one_grace_window() {
    tokio::time::pause();
    let factory = FakeFactory::new();
    factory.set_default(FakeScript {
        stop: StopScript::Hang,
        cancel_grace: Duration::from_secs(30),
        ..FakeScript::default()
    });
    let mut cfg = HostConfig::test();
    cfg.reset_grace = Duration::from_millis(80);
    let host = LiveHost::start(factory, cfg);
    let (tx, mut rx, _) = host.connect("t1").await;
    for idx in 0..4u32 {
        tx.send(wrap(WireRequest::AssignTasks(one(
            1,
            u64::from(idx) + 1,
            1,
            idx,
        ))))
        .unwrap();
        wait_ack(&mut rx, u64::from(idx) + 1).await;
    }
    drop(tx);
    drop(rx);
    let start = tokio::time::Instant::now();
    let connect = host.connect("t2");
    tokio::pin!(connect);
    let mut done = false;
    for _ in 0..20 {
        tokio::time::advance(Duration::from_millis(10)).await;
        if timeout(Duration::from_millis(1), &mut connect)
            .await
            .is_ok()
        {
            done = true;
            break;
        }
    }
    assert!(done, "reset should complete in one RESET_GRACE window");
    assert!(start.elapsed() < Duration::from_millis(200));
}

#[tokio::test]
async fn reset_discards_inflight_acks() {
    let factory = FakeFactory::new();
    factory.set_default(FakeScript {
        start: stair_worker::fake::StartScript::Hang,
        ..FakeScript::default()
    });
    let host = LiveHost::start(factory, HostConfig::test());
    let (tx, _rx, _) = host.connect("t1").await;
    tx.send(wrap(WireRequest::AssignTasks(one(1, 1, 1, 0))))
        .unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    drop(tx);
    drop(_rx);
    let (_tx2, mut rx2, _) = host.connect("t2").await;
    let extra = timeout(Duration::from_millis(150), next_resp(&mut rx2)).await;
    if let Ok(WireResponse::AssignmentAck(_)) = extra {
        panic!("Started mid-reset must not ack on the new stream");
    }
}

#[tokio::test]
async fn stale_events_after_reset_are_ignored() {
    let factory = FakeFactory::new();
    let host = LiveHost::start(factory.clone(), HostConfig::test());
    let (tx, mut rx, _) = host.connect("t1").await;
    tx.send(wrap(WireRequest::AssignTasks(one(1, 1, 1, 0))))
        .unwrap();
    wait_ack(&mut rx, 1).await;
    drop(tx);
    drop(rx);
    let (tx, mut rx, _) = host.connect("t2").await;
    tx.send(wrap(WireRequest::AssignTasks(one(2, 1, 2, 0))))
        .unwrap();
    wait_ack(&mut rx, 1).await;
    assert!(
        factory
            .log()
            .iter()
            .filter(|e| matches!(e, SlotLog::Start(id) if *id == TaskId::new(2, 0)))
            .count()
            >= 1
    );
}

#[tokio::test]
async fn second_init_during_reset_is_queued() {
    tokio::time::pause();
    let factory = FakeFactory::new();
    factory.set_default(FakeScript {
        stop: StopScript::Hang,
        cancel_grace: Duration::from_secs(30),
        ..FakeScript::default()
    });
    let mut cfg = HostConfig::test();
    cfg.reset_grace = Duration::from_millis(80);
    let host = LiveHost::start(factory, cfg);
    let (tx, mut rx, _) = host.connect("t1").await;
    tx.send(wrap(WireRequest::AssignTasks(one(1, 1, 1, 0))))
        .unwrap();
    wait_ack(&mut rx, 1).await;

    let second = host.connect("t2");
    tokio::pin!(second);
    for _ in 0..20 {
        tokio::time::advance(Duration::from_millis(10)).await;
        if timeout(Duration::from_millis(1), &mut second).await.is_ok() {
            return;
        }
    }
    panic!("second Init during reset should complete (queued, then reset over empty map)");
}

#[tokio::test]
async fn root_cancel_during_reset_exits_without_init_ack() {
    tokio::time::pause();
    let factory = FakeFactory::new();
    factory.set_default(FakeScript {
        stop: StopScript::Hang,
        cancel_grace: Duration::from_secs(30),
        ..FakeScript::default()
    });
    let mut cfg = HostConfig::test();
    cfg.reset_grace = Duration::from_millis(80);
    let host = LiveHost::start(factory.clone(), cfg);
    let (tx, mut rx, _) = host.connect("t1").await;
    tx.send(wrap(WireRequest::AssignTasks(one(1, 1, 1, 0))))
        .unwrap();
    wait_ack(&mut rx, 1).await;

    let handshake = host.try_connect("t2");
    tokio::pin!(handshake);

    // Drive the second handshake far enough that the host has provably
    // entered the reset (t1's task asked to stop) before cancelling root —
    // otherwise root.cancel() races nothing and the assertions below would
    // hold vacuously (defect: the original version of this test never
    // polled `handshake` before cancelling, so it only ever proved that a
    // stream can't connect to an already-shutting-down host).
    let mut reset_started = false;
    for _ in 0..40 {
        tokio::time::advance(Duration::from_millis(2)).await;
        let _ = timeout(Duration::from_millis(1), &mut handshake).await;
        if factory
            .log()
            .iter()
            .any(|e| matches!(e, SlotLog::Stop(_, _)))
        {
            reset_started = true;
            break;
        }
    }
    assert!(reset_started, "setup failed: reset never started");

    host.root.cancel();

    let mut handshake_result = None;
    for _ in 0..20 {
        tokio::time::advance(Duration::from_millis(10)).await;
        if let Ok(r) = timeout(Duration::from_millis(1), &mut handshake).await {
            handshake_result = Some(r);
            break;
        }
    }
    assert!(
        !matches!(handshake_result, Some(Ok(_))),
        "H3: InitAck must not complete the handshake when root cancels during reset"
    );
    for _ in 0..20 {
        tokio::time::advance(Duration::from_millis(10)).await;
        if host.done.is_finished() {
            break;
        }
    }
    assert!(
        host.done.is_finished(),
        "root cancel during reset must exit the host"
    );
    assert!(
        factory
            .log()
            .iter()
            .any(|e| matches!(e, SlotLog::Stop(_, _))),
        "reset teardown must still join"
    );
}

#[tokio::test]
async fn response_channel_full_drops_stream_not_tasks() {
    let factory = FakeFactory::new();
    factory.set_script(
        TaskId::new(1, 0),
        FakeScript {
            run: stair_worker::fake::RunScript::Flood,
            ..FakeScript::default()
        },
    );
    let host = LiveHost::start(factory.clone(), HostConfig::test());
    let (tx, mut rx, _) = host.connect("t1").await;
    tx.send(wrap(WireRequest::AssignTasks(one(1, 1, 1, 0))))
        .unwrap();
    let _ = wait_ack(&mut rx, 1).await;
    for _ in 0..80 {
        let _ = timeout(Duration::from_millis(5), next_resp(&mut rx)).await;
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        factory
            .log()
            .iter()
            .any(|e| matches!(e, SlotLog::Start(id) if *id == TaskId::new(1, 0)))
    );
    // Defect fix: prove the stream actually died, not just that tasks
    // survive — a scope-2 assign sent on the same (now dead) stream must
    // never be serviced.
    let _ = tx.send(wrap(WireRequest::AssignTasks(one(2, 1, 2, 0))));
    let mut saw_scope2_ack = false;
    let scan = async {
        loop {
            match rx.next_response().await {
                Ok(msg) => {
                    if let Some(WireResponse::AssignmentAck(a)) = msg.response
                        && a.scope_id == 2
                    {
                        saw_scope2_ack = true;
                        return;
                    }
                }
                Err(_) => return, // stream ended/errored — also proves it is dead
            }
        }
    };
    let _ = timeout(Duration::from_millis(200), scan).await;
    assert!(
        !saw_scope2_ack,
        "the dead stream must never be serviced again"
    );

    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        factory
            .log()
            .iter()
            .any(|e| matches!(e, SlotLog::Start(id) if *id == TaskId::new(1, 0))),
        "tasks stay alive after a full response channel"
    );
}

#[tokio::test]
async fn shutdown_drains_then_sends_shutdown() {
    let factory = FakeFactory::new();
    let host = LiveHost::start(factory.clone(), HostConfig::test());
    let (tx, mut rx, _) = host.connect("t1").await;
    tx.send(wrap(WireRequest::AssignTasks(one(1, 1, 1, 0))))
        .unwrap();
    wait_ack(&mut rx, 1).await;
    host.root.cancel();
    let mut saw_shutdown = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < deadline {
        match timeout(Duration::from_millis(50), next_resp(&mut rx)).await {
            Ok(WireResponse::Shutdown(_)) => {
                saw_shutdown = true;
                break;
            }
            Ok(_) => {}
            Err(_) => {}
        }
    }
    assert!(saw_shutdown);
    assert!(
        factory
            .log()
            .iter()
            .any(|e| matches!(e, SlotLog::Stop(_, _))),
        "drain must run before Shutdown"
    );
}

async fn wait_ack(rx: &mut ControlStreamResponses, version: u64) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline {
        if let Ok(WireResponse::AssignmentAck(a)) =
            timeout(Duration::from_millis(50), next_resp(rx)).await
            && a.assignment_version == version
        {
            return;
        }
    }
    panic!("timed out waiting for ack version {version}");
}

#[tokio::test]
async fn a_task_start_run_and_stop_send_task_stopped() {
    let host = LiveHost::start(FakeFactory::new(), HostConfig::test());
    let (tx, mut rx, _) = host.connect("t1").await;
    tx.send(wrap(WireRequest::AssignTasks(one(1, 1, 1, 0))))
        .unwrap();
    tx.send(wrap(WireRequest::DropScope(DropScope { scope_id: 1 })))
        .unwrap();
    let mut saw_stop = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < deadline {
        if let Ok(WireResponse::TaskStopped(_)) =
            timeout(Duration::from_millis(50), next_resp(&mut rx)).await
        {
            saw_stop = true;
        }
    }
    assert!(saw_stop, "the task started, ran and stopped");
}

/// An `Init` from the leader that holds fence epoch `term_seq`.
fn init_from(term: &str, term_seq: u64) -> Init {
    Init {
        term_seq,
        ..init(term)
    }
}

async fn open(service: &StairWorkerService, init: Init) -> Result<Stream, ConnectError> {
    let channel = duplex_channel(StairWorkerServer::new(service.clone()))
        .await
        .expect("duplex");
    open_control_stream_over_channel(channel, DEFAULT_MAX_DECODING_MESSAGE_SIZE, init)
        .await
        .map(|(tx, rx, _)| (tx, rx))
}

type Stream = (ControlStreamSender, ControlStreamResponses);

fn stops(factory: &FakeFactory) -> usize {
    let log = factory.log();
    log.iter()
        .filter(|entry| matches!(entry, SlotLog::Stop(..)))
        .count()
}

#[tokio::test]
async fn p1311_only_a_lower_term_seq_is_refused_and_it_stops_no_task() {
    let factory = FakeFactory::new();
    let host = LiveHost::start(factory.clone(), HostConfig::test());
    let (tx, mut rx) = open(&host.service, init_from("a", 5)).await.expect("first");
    tx.send(wrap(WireRequest::AssignTasks(one(1, 1, 1, 0))))
        .unwrap();
    wait_ack(&mut rx, 1).await;

    assert!(open(&host.service, init_from("old", 4)).await.is_err());
    tx.send(wrap(WireRequest::AssignTasks(one(2, 1, 2, 0))))
        .unwrap();
    wait_ack(&mut rx, 1).await;
    assert_eq!(stops(&factory), 0, "the refused stream reset the worker");

    open(&host.service, init_from("b", 5)).await.expect("equal");
    open(&host.service, init_from("c", 0)).await.expect("zero");
    // An older controller sends 0, which does not lower what was accepted.
    assert!(open(&host.service, init_from("old", 4)).await.is_err());
    open(&host.service, init_from("d", 6))
        .await
        .expect("higher");
}

/// Stops by itself after 4 s, or never, as `spec_id` 2 or 1 says.
struct Stubborn {
    ends_after: Option<Duration>,
    ended: Arc<AtomicUsize>,
}

#[async_trait]
impl Task for Stubborn {
    async fn start(&mut self, _ctx: &TaskContext) -> Result<(), TaskError> {
        Ok(())
    }

    async fn run(&mut self, ctx: &TaskContext) -> Result<(), TaskError> {
        ctx.cancel.cancelled().await;
        Ok(())
    }

    async fn stop(&mut self, _reason: StopReason) -> Result<StopReport, TaskError> {
        match self.ends_after {
            Some(delay) => tokio::time::sleep(delay).await,
            None => std::future::pending().await,
        }
        self.ended.fetch_add(1, Ordering::SeqCst);
        Ok(StopReport::default())
    }
}

struct StubbornFactory {
    ends_after: Option<Duration>,
    ended: Arc<AtomicUsize>,
}

impl TaskFactory for StubbornFactory {
    fn build(&self, _spec: &SpecBytes, _inst: &InstanceDesc) -> Result<BuiltTask, SpecError> {
        Ok(BuiltTask {
            cancel_grace: Duration::from_secs(30),
            completion: CompletionPolicy::RunsUntilCancelled,
            task: Box::new(Stubborn {
                ends_after: self.ends_after,
                ended: Arc::clone(&self.ended),
            }),
        })
    }
}

/// Runs one task under a leader at epoch 5, then opens `next`. Returns how long the reset
/// took and whether the task finished its own stop.
async fn reset_time(ends_after: Option<Duration>, next: Init) -> (Duration, bool) {
    let ended = Arc::new(AtomicUsize::new(0));
    let factory = StubbornFactory {
        ends_after,
        ended: Arc::clone(&ended),
    };
    let root = CancellationToken::new();
    let (host, _ops, service) = TaskHost::boot(factory, HostConfig::default(), root);
    tokio::spawn(host.run());
    let (tx, mut rx) = open(&service, init_from("a", 5)).await.expect("first");
    tx.send(wrap(WireRequest::AssignTasks(one(1, 1, 1, 0))))
        .unwrap();
    wait_ack(&mut rx, 1).await;

    let started = tokio::time::Instant::now();
    open(&service, next).await.expect("next");
    (started.elapsed(), ended.load(Ordering::SeqCst) == 1)
}

#[tokio::test(start_paused = true)]
async fn p1311_only_a_newer_leader_resets_in_five_seconds() {
    let secs = Duration::from_secs;
    let near = |took: Duration, want| took >= want && took < want + secs(1);

    let (took, ended) = reset_time(None, init_from("b", 6)).await;
    assert!(near(took, secs(5)) && !ended, "newer: {took:?}");
    let (took, ended) = reset_time(None, init_from("b", 5)).await;
    assert!(near(took, secs(30)) && !ended, "same epoch: {took:?}");
    let (took, ended) = reset_time(Some(secs(4)), init_from("b", 6)).await;
    assert!(near(took, secs(4)) && ended, "ends in time: {took:?}");
}
