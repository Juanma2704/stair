// SPDX-License-Identifier: Apache-2.0
use std::sync::{Arc, Mutex};

use super::*;

#[derive(Clone, Default)]
struct FakeHandler {
    state: Arc<Mutex<FakeState>>,
}

#[derive(Default)]
struct FakeState {
    resets: u32,
    applies: u32,
    drops: u32,
    resets_scope: u32,
}

impl SessionHandler for FakeHandler {
    async fn reset(&mut self, _init: &pb::worker::Init) {
        self.state.lock().unwrap().resets += 1;
    }

    async fn apply(&mut self, _assign: pb::worker::AssignTasks, _out: ResponseSender) {
        self.state.lock().unwrap().applies += 1;
    }

    async fn drop_scope(&mut self, _scope: ScopeId, _out: ResponseSender) {
        self.state.lock().unwrap().drops += 1;
    }

    async fn reset_scope(&mut self, _scope: ScopeId, _out: ResponseSender) {
        self.state.lock().unwrap().resets_scope += 1;
    }
}

fn init(term: &str, config_epoch: u64) -> pb::worker::Init {
    pb::worker::Init {
        term_id: term.to_string(),
        worker_id: 1,
        config_epoch,
        term_seq: 0,
    }
}

fn assign(scope_id: u32, assignment_version: u64) -> pb::worker::AssignTasks {
    pb::worker::AssignTasks {
        assignment_version,
        scope_id,
        specs: Vec::new(),
        task_ids_to_ack: Vec::new(),
        desired_set: None,
    }
}

fn wrap(req: WireRequest) -> pb::worker::WorkerControlRequest {
    pb::worker::WorkerControlRequest { request: Some(req) }
}

#[tokio::test]
async fn first_non_init_message_is_rejected() {
    let (responses, _rx) = ResponseSender::channel(8);
    let mut session =
        WorkerSession::new(FakeHandler::default(), responses, WorkerSessionState::new());

    let err = session
        .handle(wrap(WireRequest::DropScope(pb::worker::DropScope {
            scope_id: 1,
        })))
        .await
        .unwrap_err();

    assert_eq!(err, SessionExit::NotInitFirst);
}

#[tokio::test]
async fn handler_survives_session_churn_with_state_intact() {
    let (responses, _rx) = ResponseSender::channel(8);
    let handler = FakeHandler::default();
    let state = WorkerSessionState::new();
    let mut session = WorkerSession::new(handler.clone(), responses, state.clone());

    session
        .handle(wrap(WireRequest::Init(init("t1", 0))))
        .await
        .unwrap();
    session
        .handle(wrap(WireRequest::AssignTasks(assign(1, 1))))
        .await
        .unwrap();

    let recovered = session.into_handler();
    assert_eq!(recovered.state.lock().unwrap().resets, 1);
    assert_eq!(recovered.state.lock().unwrap().applies, 1);

    let (responses, _rx) = ResponseSender::channel(8);
    let mut next = WorkerSession::new(recovered, responses, state);
    next.handle(wrap(WireRequest::Init(init("t2", 0))))
        .await
        .unwrap();
    assert_eq!(next.handler_mut().state.lock().unwrap().resets, 2);
    assert_eq!(next.handler_mut().state.lock().unwrap().applies, 1);
}

#[tokio::test]
async fn init_resets_before_sending_init_ack() {
    let (responses, mut rx) = ResponseSender::channel(8);
    let handler = FakeHandler::default();
    let mut session = WorkerSession::new(handler.clone(), responses, WorkerSessionState::new());

    session
        .handle(wrap(WireRequest::Init(init("t1", 7))))
        .await
        .unwrap();

    assert_eq!(handler.state.lock().unwrap().resets, 1);
    assert_eq!(session.config_epoch(), Some(7));
    match rx.try_recv().unwrap().response {
        Some(WireResponse::InitAck(_)) => {}
        other => panic!("expected InitAck, got {other:?}"),
    }
}

#[tokio::test]
async fn stale_and_equal_assignment_versions_are_dropped_silently() {
    let (responses, _rx) = ResponseSender::channel(8);
    let handler = FakeHandler::default();
    let mut session = WorkerSession::new(handler.clone(), responses, WorkerSessionState::new());
    session
        .handle(wrap(WireRequest::Init(init("t1", 0))))
        .await
        .unwrap();

    session
        .handle(wrap(WireRequest::AssignTasks(assign(1, 5))))
        .await
        .unwrap();
    session
        .handle(wrap(WireRequest::AssignTasks(assign(1, 5))))
        .await
        .unwrap(); // equal
    session
        .handle(wrap(WireRequest::AssignTasks(assign(1, 3))))
        .await
        .unwrap(); // stale

    assert_eq!(handler.state.lock().unwrap().applies, 1);
}

#[tokio::test]
async fn higher_version_applies() {
    let (responses, _rx) = ResponseSender::channel(8);
    let handler = FakeHandler::default();
    let mut session = WorkerSession::new(handler.clone(), responses, WorkerSessionState::new());
    session
        .handle(wrap(WireRequest::Init(init("t1", 0))))
        .await
        .unwrap();

    session
        .handle(wrap(WireRequest::AssignTasks(assign(1, 1))))
        .await
        .unwrap();
    session
        .handle(wrap(WireRequest::AssignTasks(assign(1, 2))))
        .await
        .unwrap();

    assert_eq!(handler.state.lock().unwrap().applies, 2);
}

#[tokio::test]
async fn scope_fences_are_independent() {
    let (responses, _rx) = ResponseSender::channel(8);
    let handler = FakeHandler::default();
    let mut session = WorkerSession::new(handler.clone(), responses, WorkerSessionState::new());
    session
        .handle(wrap(WireRequest::Init(init("t1", 0))))
        .await
        .unwrap();

    session
        .handle(wrap(WireRequest::AssignTasks(assign(1, 5))))
        .await
        .unwrap();
    session
        .handle(wrap(WireRequest::AssignTasks(assign(2, 1))))
        .await
        .unwrap();

    assert_eq!(handler.state.lock().unwrap().applies, 2);
}

#[tokio::test]
async fn drop_scope_clears_the_fence() {
    let (responses, _rx) = ResponseSender::channel(8);
    let handler = FakeHandler::default();
    let mut session = WorkerSession::new(handler.clone(), responses, WorkerSessionState::new());
    session
        .handle(wrap(WireRequest::Init(init("t1", 0))))
        .await
        .unwrap();

    session
        .handle(wrap(WireRequest::AssignTasks(assign(1, 5))))
        .await
        .unwrap();
    session
        .handle(wrap(WireRequest::DropScope(pb::worker::DropScope {
            scope_id: 1,
        })))
        .await
        .unwrap();
    // Without the fence clear, version 1 <= 5 would be dropped.
    session
        .handle(wrap(WireRequest::AssignTasks(assign(1, 1))))
        .await
        .unwrap();

    assert_eq!(handler.state.lock().unwrap().applies, 2);
    assert_eq!(handler.state.lock().unwrap().drops, 1);
}

#[tokio::test]
async fn reset_scope_clears_the_fence() {
    let (responses, _rx) = ResponseSender::channel(8);
    let handler = FakeHandler::default();
    let mut session = WorkerSession::new(handler.clone(), responses, WorkerSessionState::new());
    session
        .handle(wrap(WireRequest::Init(init("t1", 0))))
        .await
        .unwrap();

    session
        .handle(wrap(WireRequest::AssignTasks(assign(1, 5))))
        .await
        .unwrap();
    session
        .handle(wrap(WireRequest::ResetScope(pb::worker::ResetScope {
            scope_id: 1,
        })))
        .await
        .unwrap();
    session
        .handle(wrap(WireRequest::AssignTasks(assign(1, 1))))
        .await
        .unwrap();

    assert_eq!(handler.state.lock().unwrap().applies, 2);
    assert_eq!(handler.state.lock().unwrap().resets_scope, 1);
}

#[tokio::test]
async fn mid_stream_init_same_term_is_rejected_without_resetting_again() {
    let (responses, _rx) = ResponseSender::channel(8);
    let handler = FakeHandler::default();
    let mut session = WorkerSession::new(handler.clone(), responses, WorkerSessionState::new());
    session
        .handle(wrap(WireRequest::Init(init("t1", 0))))
        .await
        .unwrap();

    let err = session
        .handle(wrap(WireRequest::Init(init("t1", 0))))
        .await
        .unwrap_err();

    assert_eq!(err, SessionExit::NotInitFirst);
    assert_eq!(handler.state.lock().unwrap().resets, 1);
}

#[tokio::test]
async fn mid_stream_init_with_different_term_is_a_term_mismatch() {
    let (responses, _rx) = ResponseSender::channel(8);
    let handler = FakeHandler::default();
    let mut session = WorkerSession::new(handler.clone(), responses, WorkerSessionState::new());
    session
        .handle(wrap(WireRequest::Init(init("t1", 0))))
        .await
        .unwrap();

    let err = session
        .handle(wrap(WireRequest::Init(init("t2", 0))))
        .await
        .unwrap_err();

    assert_eq!(err, SessionExit::TermMismatch);
    assert_eq!(handler.state.lock().unwrap().resets, 1);
}

#[tokio::test]
async fn a_newer_streams_init_fences_out_an_older_open_session() {
    let state = WorkerSessionState::new();
    let (resp_a, _rx_a) = ResponseSender::channel(8);
    let (resp_b, _rx_b) = ResponseSender::channel(8);
    let mut session_a = WorkerSession::new(FakeHandler::default(), resp_a, state.clone());
    let mut session_b = WorkerSession::new(FakeHandler::default(), resp_b, state.clone());

    session_a
        .handle(wrap(WireRequest::Init(init("t1", 0))))
        .await
        .unwrap();
    session_b
        .handle(wrap(WireRequest::Init(init("t2", 0))))
        .await
        .unwrap();

    let err = session_a
        .handle(wrap(WireRequest::DropScope(pb::worker::DropScope {
            scope_id: 1,
        })))
        .await
        .unwrap_err();

    assert_eq!(err, SessionExit::TermMismatch);
}

#[tokio::test]
async fn full_response_channel_is_a_session_error() {
    let (responses, _rx) = ResponseSender::channel(1);
    responses
        .try_send(pb::worker::WorkerControlResponse { response: None })
        .unwrap();
    let mut session =
        WorkerSession::new(FakeHandler::default(), responses, WorkerSessionState::new());

    let err = session
        .handle(wrap(WireRequest::Init(init("t1", 0))))
        .await
        .unwrap_err();

    assert_eq!(err, SessionExit::ResponseChannelFull);
}

#[tokio::test]
async fn handler_survives_session_churn_via_into_handler() {
    struct Counter {
        resets: u32,
    }

    impl SessionHandler for Counter {
        async fn reset(&mut self, _init: &pb::worker::Init) {
            self.resets += 1;
        }

        async fn apply(&mut self, _assign: pb::worker::AssignTasks, _out: ResponseSender) {}

        async fn drop_scope(&mut self, _scope: ScopeId, _out: ResponseSender) {}

        async fn reset_scope(&mut self, _scope: ScopeId, _out: ResponseSender) {}
    }

    let (responses, _rx) = ResponseSender::channel(8);
    let mut session =
        WorkerSession::new(Counter { resets: 0 }, responses, WorkerSessionState::new());

    session
        .handle(wrap(WireRequest::Init(init("t1", 0))))
        .await
        .unwrap();

    assert_eq!(session.handler_mut().resets, 1);
    let recovered = session.into_handler();
    assert_eq!(recovered.resets, 1);
}

#[test]
fn session_exit_into_status_maps_protocol_violations() {
    assert!(SessionExit::StreamEnded.into_status().is_none());
    assert_eq!(
        SessionExit::NotInitFirst.into_status().unwrap().code(),
        tonic::Code::InvalidArgument
    );
    assert_eq!(
        SessionExit::TermMismatch.into_status().unwrap().code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(
        SessionExit::ResponseChannelFull
            .into_status()
            .unwrap()
            .code(),
        tonic::Code::ResourceExhausted
    );
}

#[test]
fn reserved_response_field_7_decodes_to_no_response() {
    use prost::Message;
    let frame = [0x3A, 0x00]; // field 7, length-delimited, empty: the retired offset response
    let decoded = pb::worker::WorkerControlResponse::decode(&frame[..]).expect("decodes");
    assert!(decoded.response.is_none());
}
