// SPDX-License-Identifier: Apache-2.0
//! Fake-worker integration tests — client (ticket 2) ↔ `WorkerControlService`
//! (ticket 3) over an in-memory duplex transport (`testing.rs`, ticket 4).
//! One named test per row of `PHASE1_P1.1_WIRE_STAIR_CONTROL.md` §6.

use std::collections::HashMap;
use std::time::Duration;

use proptest::prelude::*;
use stair_control::pb::worker::stair_worker_client::StairWorkerClient;
use stair_control::pb::worker::stair_worker_server::{StairWorker, StairWorkerServer};
use stair_control::pb::worker::worker_control_request::Request as WireRequest;
use stair_control::pb::worker::worker_control_response::Response as WireResponse;
use stair_control::pb::worker::{
    AssignTasks, Completed, DropScope, Init, ResetScope, Shutdown, TaskProgress, TaskSpecGroup,
    WorkerControlRequest, WorkerControlResponse, task_progress,
};
use stair_control::testing::{DuplexWorker, FakeHandler, duplex_channel};
use stair_control::{
    ConnectError, ControlStreamError, ControlStreamResponses, ControlStreamSender,
    RESPONSE_CHANNEL_CAPACITY, ResponseSender, ScopeId, WorkerSession, WorkerSessionState,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::{ReceiverStream, UnboundedReceiverStream};
use tonic::{Code, Request, Response, Status, Streaming};

const MAX_DECODE: usize = 4 * 1024 * 1024;

fn init(term: &str, config_epoch: u64) -> Init {
    Init {
        term_id: term.to_string(),
        worker_id: 1,
        config_epoch,
        term_seq: 0,
    }
}

fn assign(scope_id: u32, assignment_version: u64, task_ids_to_ack: Vec<u64>) -> AssignTasks {
    AssignTasks {
        assignment_version,
        scope_id,
        specs: Vec::new(),
        task_ids_to_ack,
        desired_set: None,
    }
}

fn wrap(req: WireRequest) -> WorkerControlRequest {
    WorkerControlRequest { request: Some(req) }
}

fn duplex_worker(handler: FakeHandler) -> DuplexWorker<FakeHandler> {
    DuplexWorker::new(handler, MAX_DECODE)
}

/// Connect, apply one harmless `AssignTasks` (so `FakeHandler` has handed
/// out a `ResponseSender` to capture), and drain its ack.
async fn connected_with_response_sender(
    worker: &DuplexWorker<FakeHandler>,
    handler: &FakeHandler,
) -> (ControlStreamSender, ControlStreamResponses, ResponseSender) {
    let (sender, mut responses, _ack) = worker.connect(init("t1", 0)).await.unwrap();
    sender
        .send(wrap(WireRequest::AssignTasks(assign(1, 1, Vec::new()))))
        .unwrap();
    let _ = responses.next_response().await.unwrap();
    let out = handler.last_response_sender().unwrap();
    (sender, responses, out)
}

// --- rule 1: Init first, both ways -----------------------------------

#[tokio::test]
async fn init_first_both_ways() {
    let handler = FakeHandler::new();
    let worker = duplex_worker(handler);

    let channel = worker.channel().await.unwrap();
    let mut client = StairWorkerClient::new(channel);
    let (tx, rx) = mpsc::unbounded_channel();
    tx.send(wrap(WireRequest::DropScope(DropScope { scope_id: 1 })))
        .unwrap();
    let response = client
        .control_stream(UnboundedReceiverStream::new(rx))
        .await
        .unwrap();
    let status = response.into_inner().message().await.unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);

    // A well-formed Init on a fresh stream still works: the client helper
    // returns InitAck.
    let (_sender, _responses, _ack) = worker.connect(init("t1", 0)).await.unwrap();
}

struct BadHandshakeWorker;

#[tonic::async_trait]
impl StairWorker for BadHandshakeWorker {
    type ControlStreamStream = ReceiverStream<Result<WorkerControlResponse, Status>>;

    async fn control_stream(
        &self,
        _request: Request<Streaming<WorkerControlRequest>>,
    ) -> Result<Response<Self::ControlStreamStream>, Status> {
        let (tx, rx) = mpsc::channel(1);
        let _ = tx.try_send(Ok(WorkerControlResponse {
            response: Some(WireResponse::Shutdown(Shutdown {})),
        }));
        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

#[tokio::test]
async fn client_rejects_non_init_ack_first_response() {
    let channel = duplex_channel(StairWorkerServer::new(BadHandshakeWorker))
        .await
        .unwrap();

    let err = stair_control::open_control_stream_over_channel(channel, MAX_DECODE, init("t1", 0))
        .await
        .err()
        .unwrap();

    assert!(matches!(err, ConnectError::UnexpectedFirstResponse(_)));
}

// --- rule 2: new stream resets before InitAck --------------------------

#[tokio::test]
async fn new_stream_resets_before_init_ack() {
    let handler = FakeHandler::new();
    let gate = handler.gate_next_reset();
    let worker = duplex_worker(handler.clone());

    let connecting = tokio::spawn(async move { worker.connect(init("t1", 0)).await });

    gate.started.await.unwrap();
    assert!(!connecting.is_finished());
    assert!(handler.reset_calls().is_empty());

    let _ = gate.release.send(());
    let (_sender, _responses, _ack) = connecting.await.unwrap().unwrap();
    assert_eq!(handler.reset_calls().len(), 1);
}

#[tokio::test]
async fn requests_during_reset_are_not_processed_before_init_ack() {
    let handler = FakeHandler::new();
    let gate = handler.gate_next_reset();
    let worker = duplex_worker(handler.clone());

    let channel = worker.channel().await.unwrap();
    let mut client = StairWorkerClient::new(channel);
    let (tx, rx) = mpsc::unbounded_channel();
    tx.send(wrap(WireRequest::Init(init("t1", 0)))).unwrap();
    tx.send(wrap(WireRequest::AssignTasks(assign(1, 1, Vec::new()))))
        .unwrap();
    let response = client
        .control_stream(UnboundedReceiverStream::new(rx))
        .await
        .unwrap();
    let mut responses = response.into_inner();

    gate.started.await.unwrap();
    assert!(handler.apply_calls().is_empty());

    let _ = gate.release.send(());
    let first = responses.message().await.unwrap().unwrap();
    assert!(matches!(first.response, Some(WireResponse::InitAck(_))));

    let second = responses.message().await.unwrap().unwrap();
    assert!(matches!(
        second.response,
        Some(WireResponse::AssignmentAck(_))
    ));
    assert_eq!(handler.apply_calls().len(), 1);
}

// --- rule 3: term_id fencing --------------------------------------------

#[tokio::test]
async fn later_init_replaces_session() {
    let handler = FakeHandler::new();
    let worker = duplex_worker(handler.clone());

    let _first = worker.connect(init("t1", 0)).await.unwrap();
    let _second = worker.connect(init("t2", 0)).await.unwrap();

    let resets = handler.reset_calls();
    assert_eq!(resets.len(), 2);
    assert_eq!(resets[0].term_id, "t1");
    assert_eq!(resets[1].term_id, "t2");
}

#[tokio::test]
async fn cross_term_request_on_open_stream_rejected() {
    let handler = FakeHandler::new();
    let worker = duplex_worker(handler.clone());

    let (sender_a, mut responses_a, _ack_a) = worker.connect(init("t1", 0)).await.unwrap();
    let _session_b = worker.connect(init("t2", 0)).await.unwrap();

    sender_a
        .send(wrap(WireRequest::DropScope(DropScope { scope_id: 1 })))
        .unwrap();

    match responses_a.next_response().await.unwrap_err() {
        ControlStreamError::Rpc(status) => assert_eq!(status.code(), Code::FailedPrecondition),
        other => panic!("expected a FAILED_PRECONDITION status, got {other:?}"),
    }
    assert!(handler.drop_scope_calls().is_empty());
}

// --- rule 4: assignment_version fencing ---------------------------------

#[tokio::test]
async fn reassign_at_same_version_applies_after_reset() {
    let handler = FakeHandler::new();
    let worker = duplex_worker(handler.clone());

    let (sender_a, mut responses_a, _ack_a) = worker.connect(init("t1", 0)).await.unwrap();
    sender_a
        .send(wrap(WireRequest::AssignTasks(assign(1, 5, Vec::new()))))
        .unwrap();
    assert!(matches!(
        responses_a.next_response().await.unwrap().response,
        Some(WireResponse::AssignmentAck(_))
    ));
    drop(sender_a);
    drop(responses_a);

    // A reconnect at the SAME version applies again — reset cleared the
    // fence (worker-task-contract.md §3).
    let (sender_b, mut responses_b, _ack_b) = worker.connect(init("t1", 0)).await.unwrap();
    sender_b
        .send(wrap(WireRequest::AssignTasks(assign(1, 5, Vec::new()))))
        .unwrap();
    assert!(matches!(
        responses_b.next_response().await.unwrap().response,
        Some(WireResponse::AssignmentAck(_))
    ));

    assert_eq!(handler.apply_calls().len(), 2);
}

#[tokio::test]
async fn stale_assignment_version_dropped() {
    let handler = FakeHandler::new();
    let worker = duplex_worker(handler.clone());
    let (sender, mut responses, _ack) = worker.connect(init("t1", 0)).await.unwrap();

    sender
        .send(wrap(WireRequest::AssignTasks(assign(1, 5, Vec::new()))))
        .unwrap();
    let _ = responses.next_response().await.unwrap();

    // Stale — dropped silently, no ack. Prove it by sending a
    // distinguishable follow-up on another scope and observing it arrives
    // next, not an extra ack for scope 1.
    sender
        .send(wrap(WireRequest::AssignTasks(assign(1, 3, Vec::new()))))
        .unwrap();
    sender
        .send(wrap(WireRequest::AssignTasks(assign(2, 1, Vec::new()))))
        .unwrap();

    match responses.next_response().await.unwrap().response {
        Some(WireResponse::AssignmentAck(ack)) => assert_eq!(ack.scope_id, 2),
        other => panic!("expected scope 2's ack next, got {other:?}"),
    }
    assert_eq!(handler.apply_calls().len(), 2);
}

#[tokio::test]
async fn equal_version_is_dropped() {
    let handler = FakeHandler::new();
    let worker = duplex_worker(handler.clone());
    let (sender, mut responses, _ack) = worker.connect(init("t1", 0)).await.unwrap();

    sender
        .send(wrap(WireRequest::AssignTasks(assign(1, 5, Vec::new()))))
        .unwrap();
    let _ = responses.next_response().await.unwrap();

    sender
        .send(wrap(WireRequest::AssignTasks(assign(1, 5, Vec::new()))))
        .unwrap();
    sender
        .send(wrap(WireRequest::AssignTasks(assign(2, 1, Vec::new()))))
        .unwrap();

    match responses.next_response().await.unwrap().response {
        Some(WireResponse::AssignmentAck(ack)) => assert_eq!(ack.scope_id, 2),
        other => panic!("expected scope 2's ack next, got {other:?}"),
    }
    assert_eq!(handler.apply_calls().len(), 2);
}

#[tokio::test]
async fn scope_fences_are_independent() {
    let handler = FakeHandler::new();
    let worker = duplex_worker(handler.clone());
    let (sender, mut responses, _ack) = worker.connect(init("t1", 0)).await.unwrap();

    sender
        .send(wrap(WireRequest::AssignTasks(assign(1, 5, Vec::new()))))
        .unwrap();
    sender
        .send(wrap(WireRequest::AssignTasks(assign(2, 1, Vec::new()))))
        .unwrap();

    for _ in 0..2 {
        assert!(matches!(
            responses.next_response().await.unwrap().response,
            Some(WireResponse::AssignmentAck(_))
        ));
    }
    assert_eq!(handler.apply_calls().len(), 2);
}

// --- rule 5 / ack & failure plumbing -------------------------------------

#[tokio::test]
async fn assignment_ack_correlates() {
    let handler = FakeHandler::new();
    let worker = duplex_worker(handler.clone());
    let (sender, mut responses, _ack) = worker.connect(init("t1", 0)).await.unwrap();

    sender
        .send(wrap(WireRequest::AssignTasks(assign(3, 7, vec![10, 11]))))
        .unwrap();

    match responses.next_response().await.unwrap().response {
        Some(WireResponse::AssignmentAck(ack)) => {
            assert_eq!(ack.assignment_version, 7);
            assert_eq!(ack.scope_id, 3);
            assert_eq!(ack.task_ids, vec![10, 11]);
        }
        other => panic!("expected AssignmentAck, got {other:?}"),
    }
}

#[tokio::test]
async fn scope_failure_keeps_session() {
    let handler = FakeHandler::new();
    let worker = duplex_worker(handler.clone());
    let (sender, mut responses, _ack) = worker.connect(init("t1", 0)).await.unwrap();

    handler.fail_next_apply(Some(42), "boom", 9);
    sender
        .send(wrap(WireRequest::AssignTasks(assign(1, 1, Vec::new()))))
        .unwrap();
    match responses.next_response().await.unwrap().response {
        Some(WireResponse::ScopeFailure(failure)) => {
            assert_eq!(failure.task_id, Some(42));
            assert_eq!(failure.error, "boom");
            assert_eq!(failure.score, 9);
        }
        other => panic!("expected ScopeFailure, got {other:?}"),
    }

    // The session survives: a later AssignTasks still applies.
    sender
        .send(wrap(WireRequest::AssignTasks(assign(1, 2, Vec::new()))))
        .unwrap();
    assert!(matches!(
        responses.next_response().await.unwrap().response,
        Some(WireResponse::AssignmentAck(_))
    ));
    assert_eq!(handler.apply_calls().len(), 2);
}

// --- rule 10: DropScope / ResetScope --------------------------------------

#[tokio::test]
async fn reset_scope_clears_scope_fence_and_acks() {
    let handler = FakeHandler::new();
    let worker = duplex_worker(handler.clone());
    let (sender, mut responses, _ack) = worker.connect(init("t1", 0)).await.unwrap();

    sender
        .send(wrap(WireRequest::AssignTasks(assign(1, 5, Vec::new()))))
        .unwrap();
    let _ = responses.next_response().await.unwrap();

    sender
        .send(wrap(WireRequest::ResetScope(ResetScope { scope_id: 1 })))
        .unwrap();
    match responses.next_response().await.unwrap().response {
        Some(WireResponse::ScopeResetAck(ack)) => {
            assert_eq!(ack.scope_id, 1);
            assert_eq!(ack.root_error, None);
        }
        other => panic!("expected ScopeResetAck, got {other:?}"),
    }

    // Fence cleared: version 1 now applies even though 5 was already seen.
    sender
        .send(wrap(WireRequest::AssignTasks(assign(1, 1, Vec::new()))))
        .unwrap();
    assert!(matches!(
        responses.next_response().await.unwrap().response,
        Some(WireResponse::AssignmentAck(_))
    ));
    assert_eq!(handler.apply_calls().len(), 2);
    assert_eq!(handler.reset_scope_calls(), vec![ScopeId::new(1)]);
}

#[tokio::test]
async fn drop_scope_stops_scope_only() {
    let handler = FakeHandler::new();
    let worker = duplex_worker(handler.clone());
    let (sender, mut responses, _ack) = worker.connect(init("t1", 0)).await.unwrap();

    sender
        .send(wrap(WireRequest::AssignTasks(assign(1, 5, Vec::new()))))
        .unwrap();
    sender
        .send(wrap(WireRequest::AssignTasks(assign(2, 5, Vec::new()))))
        .unwrap();
    let _ = responses.next_response().await.unwrap();
    let _ = responses.next_response().await.unwrap();

    sender
        .send(wrap(WireRequest::DropScope(DropScope { scope_id: 1 })))
        .unwrap();

    // Scope 2 is untouched by scope 1's drop.
    sender
        .send(wrap(WireRequest::AssignTasks(assign(2, 6, Vec::new()))))
        .unwrap();
    assert!(matches!(
        responses.next_response().await.unwrap().response,
        Some(WireResponse::AssignmentAck(_))
    ));

    assert_eq!(handler.drop_scope_calls(), vec![ScopeId::new(1)]);
    assert_eq!(handler.apply_calls().len(), 3);
}

#[tokio::test]
async fn task_progress_and_scope_reset_ack_reach_the_controller() {
    let handler = FakeHandler::new();
    let worker = duplex_worker(handler.clone());
    let (sender, mut responses, _ack) = worker.connect(init("t1", 0)).await.unwrap();

    sender
        .send(wrap(WireRequest::AssignTasks(assign(1, 1, Vec::new()))))
        .unwrap();
    let _ = responses.next_response().await.unwrap();

    handler
        .send(WorkerControlResponse {
            response: Some(WireResponse::Progress(TaskProgress {
                task_id: 99,
                scope_id: 1,
                progress: Some(task_progress::Progress::Completed(Completed {})),
            })),
        })
        .unwrap();
    match responses.next_response().await.unwrap().response {
        Some(WireResponse::Progress(TaskProgress {
            progress: Some(task_progress::Progress::Completed(_)),
            ..
        })) => {}
        other => panic!("expected TaskProgress{{Completed}}, got {other:?}"),
    }

    sender
        .send(wrap(WireRequest::ResetScope(ResetScope { scope_id: 1 })))
        .unwrap();
    assert!(matches!(
        responses.next_response().await.unwrap().response,
        Some(WireResponse::ScopeResetAck(_))
    ));
}

// --- rule 8: bounded worker -> controller channel -------------------------

#[tokio::test]
async fn response_channel_full_is_a_session_error() {
    let handler = FakeHandler::new();
    handler.flood_next_apply(RESPONSE_CHANNEL_CAPACITY + 5);
    let worker = duplex_worker(handler);
    let (sender, mut responses, _ack) = worker.connect(init("t1", 0)).await.unwrap();

    sender
        .send(wrap(WireRequest::AssignTasks(assign(1, 1, Vec::new()))))
        .unwrap();

    match responses.next_response().await.unwrap_err() {
        ControlStreamError::Rpc(status) => assert_eq!(status.code(), Code::ResourceExhausted),
        other => panic!("expected RESOURCE_EXHAUSTED, got {other:?}"),
    }
}

// --- rule 6: stream drop != task teardown ---------------------------------

#[tokio::test]
async fn stream_drop_does_not_reset_handler() {
    let handler = FakeHandler::new();
    let worker = duplex_worker(handler.clone());

    let (sender_a, responses_a, _ack_a) = worker.connect(init("t1", 0)).await.unwrap();
    assert_eq!(handler.reset_calls().len(), 1);

    drop(sender_a);
    drop(responses_a);
    tokio::time::sleep(Duration::from_millis(20)).await; // let the server notice the peer is gone
    assert_eq!(handler.reset_calls().len(), 1);

    let _second = worker.connect(init("t2", 0)).await.unwrap();
    assert_eq!(handler.reset_calls().len(), 2);
}

#[tokio::test]
async fn init_mid_stream_rejected() {
    let handler = FakeHandler::new();
    let worker = duplex_worker(handler.clone());
    let (sender, mut responses, _ack) = worker.connect(init("t1", 0)).await.unwrap();

    sender.send(wrap(WireRequest::Init(init("t1", 0)))).unwrap();

    match responses.next_response().await.unwrap_err() {
        ControlStreamError::Rpc(status) => assert_eq!(status.code(), Code::InvalidArgument),
        other => panic!("expected INVALID_ARGUMENT, got {other:?}"),
    }
    assert_eq!(handler.reset_calls().len(), 1);
}

// --- rule 9: graceful Shutdown then await close ---------------------------

#[tokio::test]
async fn shutdown_waits_for_close() {
    let handler = FakeHandler::new();
    let worker = duplex_worker(handler.clone());
    let (_sender, mut responses, out) = connected_with_response_sender(&worker, &handler).await;

    out.try_send(WorkerControlResponse {
        response: Some(WireResponse::Shutdown(Shutdown {})),
    })
    .unwrap();
    assert!(matches!(
        responses.next_response().await.unwrap().response,
        Some(WireResponse::Shutdown(_))
    ));

    let closed = tokio::spawn(async move { out.closed().await });
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!closed.is_finished()); // the controller hasn't dropped its handles yet
    closed.abort();
}

#[tokio::test]
async fn shutdown_then_controller_drop_resolves_closed() {
    let handler = FakeHandler::new();
    let worker = duplex_worker(handler.clone());
    let (sender, responses, out) = connected_with_response_sender(&worker, &handler).await;

    out.try_send(WorkerControlResponse {
        response: Some(WireResponse::Shutdown(Shutdown {})),
    })
    .unwrap();
    let closed = tokio::spawn(async move { out.closed().await });

    drop(sender);
    drop(responses);

    tokio::time::timeout(Duration::from_secs(5), closed)
        .await
        .unwrap()
        .unwrap();
}

// --- rpc-client-stack.md §1: explicit message-size limits -----------------

#[tokio::test]
async fn oversized_assignment_round_trips() {
    const BIG: usize = 8 * 1024 * 1024;
    const BLOB_LEN: usize = 5 * 1024 * 1024; // > tonic's 4 MiB default

    let handler = FakeHandler::new();
    let worker = DuplexWorker::new(handler.clone(), BIG);
    let (sender, mut responses, _ack) = worker.connect(init("t1", 0)).await.unwrap();

    let mut oversized = assign(1, 1, Vec::new());
    oversized.specs.push(TaskSpecGroup {
        spec_id: 1,
        spec_blob: vec![7u8; BLOB_LEN].into(),
        instances: Vec::new(),
    });
    sender
        .send(wrap(WireRequest::AssignTasks(oversized)))
        .unwrap();

    assert!(matches!(
        responses.next_response().await.unwrap().response,
        Some(WireResponse::AssignmentAck(_))
    ));
    let applied = handler.apply_calls();
    assert_eq!(applied.len(), 1);
    assert_eq!(applied[0].specs[0].spec_blob.len(), BLOB_LEN);
}

// --- fence proptest --------------------------------------------------------

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    #[test]
    fn fence_keeps_a_strictly_increasing_subsequence_per_scope(
        events in proptest::collection::vec((0u32..4, 0u64..20), 1..200)
    ) {
        let handler = FakeHandler::new();
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let session_handler = handler.clone();

        rt.block_on(async move {
            let (responses, _rx) = ResponseSender::channel(4096);
            let mut session = WorkerSession::new(session_handler, responses, WorkerSessionState::new());
            session.handle(wrap(WireRequest::Init(init("t1", 0)))).await.unwrap();

            for (scope, version) in &events {
                let _ = session
                    .handle(wrap(WireRequest::AssignTasks(assign(*scope, *version, Vec::new()))))
                    .await;
            }
        });

        let mut per_scope: HashMap<u32, Vec<u64>> = HashMap::new();
        for call in handler.apply_calls() {
            per_scope.entry(call.scope_id).or_default().push(call.assignment_version);
        }
        for versions in per_scope.values() {
            for pair in versions.windows(2) {
                prop_assert!(pair[0] < pair[1]);
            }
        }
    }
}
