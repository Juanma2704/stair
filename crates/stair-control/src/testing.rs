// SPDX-License-Identifier: Apache-2.0
//! Fake-worker integration harness, `feature = "test-util"`: an in-memory
//! (`tokio::io::duplex`) transport plus a scriptable `SessionHandler`
//! (overrides the trait's `todo!` defaults with real test behavior) —
//! `PHASE1_P1.1_WIRE_STAIR_CONTROL.md` §6. No real socket, no
//! `StairControl` server, no task host. Exported so `stair-worker`'s own
//! tests can reuse it later instead of rebuilding a duplex harness.

use std::sync::{Arc, Mutex};

use tokio::sync::oneshot;
use tonic::transport::{Channel, Endpoint, Server, Uri};

use crate::client::ConnectError;
use crate::ids::ScopeId;
use crate::pb;
use crate::pb::worker::stair_worker_server::{StairWorker, StairWorkerServer};
use crate::pb::worker::worker_control_response::Response as WireResponse;
use crate::service::WorkerControlService;
use crate::session::{ResponseChannelFull, ResponseSender, SessionHandler};

/// tonic's own built-in default — used here only as a named, explicit
/// constant (`ConfiguredEndpoint`'s "no hidden default" ethos, ticket 2);
/// `DuplexWorker::new` always takes a size, never assumes one.
pub const DEFAULT_MAX_DECODING_MESSAGE_SIZE: usize = 4 * 1024 * 1024;

/// Large enough that the duplex pipe itself is never the bottleneck for
/// this harness's largest payload (`oversized_assignment_round_trips`).
const DUPLEX_BUFFER: usize = 8 * 1024 * 1024;

fn worker_response(resp: WireResponse) -> pb::worker::WorkerControlResponse {
    pb::worker::WorkerControlResponse {
        response: Some(resp),
    }
}

/// What `FakeHandler::apply` does with the next `AssignTasks` it receives.
/// One-shot: reverts to `Ack` after firing once.
#[derive(Clone, Default)]
enum ApplyOutcome {
    /// Emit `AssignmentAck { assignment_version, scope_id, task_ids:
    /// task_ids_to_ack }` — the default, matching a task host once every
    /// acked id has started.
    #[default]
    Ack,
    /// Emit `ScopeFailure` instead of an ack.
    Failure {
        task_id: Option<u64>,
        error: String,
        score: i32,
    },
    /// Emit nothing.
    Silent,
    /// Keep emitting nothing on every `apply` until the test calls
    /// [`FakeHandler::resume_acks`]. Unlike [`Self::Silent`], this is not
    /// one-shot — it is how a test proves an unacked push is not `prev`.
    Hold,
    /// Call `try_send` on the given `AssignmentAck` `count` times with no
    /// `.await` between them — deterministically overflows a bounded
    /// channel of any capacity smaller than `count`
    /// (`response_channel_full_is_a_session_error`).
    Flood(usize),
}

#[derive(Default)]
struct FakeState {
    resets: Vec<pb::worker::Init>,
    applies: Vec<pb::worker::AssignTasks>,
    drop_scopes: Vec<ScopeId>,
    reset_scopes: Vec<ScopeId>,
    apply_outcome: ApplyOutcome,
    /// The `ResponseSender` most recently handed to `apply` / `drop_scope`
    /// / `reset_scope` — lets a test emit an out-of-band
    /// response (e.g. `TaskProgress`, `Shutdown`) the way a real task
    /// completing later would, outside the call that produced the sender.
    last_responses: Option<ResponseSender>,
    /// Set by `gate_next_reset`: `reset()` signals `started`, then awaits
    /// `release` before returning — lets a test prove ordering (rule 2)
    /// without relying on wall-clock sleeps.
    reset_gate: Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>,
}

/// Records every `SessionHandler` call and scripts what `apply` emits.
/// `Clone` (`Arc`-backed) — the clone handed to `WorkerControlService`
/// shares state with whatever clone a test kept for itself.
#[derive(Clone, Default)]
pub struct FakeHandler {
    state: Arc<Mutex<FakeState>>,
}

/// Returned by `FakeHandler::gate_next_reset`. Await `started` to know
/// `reset()` has been entered; send on `release` to let it complete.
pub struct ResetGate {
    pub started: oneshot::Receiver<()>,
    pub release: oneshot::Sender<()>,
}

impl FakeHandler {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn reset_calls(&self) -> Vec<pb::worker::Init> {
        self.state.lock().unwrap().resets.clone()
    }

    pub fn apply_calls(&self) -> Vec<pb::worker::AssignTasks> {
        self.state.lock().unwrap().applies.clone()
    }

    pub fn drop_scope_calls(&self) -> Vec<ScopeId> {
        self.state.lock().unwrap().drop_scopes.clone()
    }

    pub fn reset_scope_calls(&self) -> Vec<ScopeId> {
        self.state.lock().unwrap().reset_scopes.clone()
    }

    /// The next `apply()` reports `ScopeFailure` instead of an ack.
    pub fn fail_next_apply(&self, task_id: Option<u64>, error: impl Into<String>, score: i32) {
        self.state.lock().unwrap().apply_outcome = ApplyOutcome::Failure {
            task_id,
            error: error.into(),
            score,
        };
    }

    /// The next `apply()` emits nothing.
    pub fn silence_next_apply(&self) {
        self.state.lock().unwrap().apply_outcome = ApplyOutcome::Silent;
    }

    /// Every `apply()` stays silent until [`Self::resume_acks`].
    pub fn hold_acks(&self) {
        self.state.lock().unwrap().apply_outcome = ApplyOutcome::Hold;
    }

    /// Return `apply()` to the default `AssignmentAck`.
    pub fn resume_acks(&self) {
        self.state.lock().unwrap().apply_outcome = ApplyOutcome::Ack;
    }

    /// The next `apply()` floods its `ResponseSender` with `count`
    /// synchronous `try_send`s instead of one ack.
    pub fn flood_next_apply(&self, count: usize) {
        self.state.lock().unwrap().apply_outcome = ApplyOutcome::Flood(count);
    }

    /// Gate the *next* `reset()` call: it will signal `started` and then
    /// block on `release`.
    pub fn gate_next_reset(&self) -> ResetGate {
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        self.state.lock().unwrap().reset_gate = Some((started_tx, release_rx));
        ResetGate {
            started: started_rx,
            release: release_tx,
        }
    }

    /// The `ResponseSender` most recently handed to `apply` / `drop_scope`
    /// / `reset_scope`, for sending an out-of-band response.
    pub fn last_response_sender(&self) -> Option<ResponseSender> {
        self.state.lock().unwrap().last_responses.clone()
    }

    /// Send an arbitrary response over `last_response_sender()`.
    pub fn send(&self, resp: pb::worker::WorkerControlResponse) -> Result<(), ResponseChannelFull> {
        self.last_response_sender()
            .expect("send() called before any SessionHandler call handed out a ResponseSender")
            .try_send(resp)
    }
}

impl SessionHandler for FakeHandler {
    async fn reset(&mut self, init: &pb::worker::Init) {
        let gate = self.state.lock().unwrap().reset_gate.take();
        if let Some((started, release)) = gate {
            let _ = started.send(());
            let _ = release.await;
        }
        self.state.lock().unwrap().resets.push(init.clone());
    }

    async fn apply(&mut self, assign: pb::worker::AssignTasks, out: ResponseSender) {
        let outcome = {
            let mut state = self.state.lock().unwrap();
            state.last_responses = Some(out.clone());
            state.applies.push(assign.clone());
            match &state.apply_outcome {
                ApplyOutcome::Hold => ApplyOutcome::Hold,
                _ => std::mem::take(&mut state.apply_outcome),
            }
        };

        match outcome {
            ApplyOutcome::Ack => {
                let _ = out.try_send(worker_response(WireResponse::AssignmentAck(
                    pb::worker::AssignmentAck {
                        assignment_version: assign.assignment_version,
                        scope_id: assign.scope_id,
                        task_ids: assign.task_ids_to_ack,
                    },
                )));
            }
            ApplyOutcome::Failure {
                task_id,
                error,
                score,
            } => {
                let _ = out.try_send(worker_response(WireResponse::ScopeFailure(
                    pb::worker::ScopeFailure {
                        scope_id: assign.scope_id,
                        task_id,
                        error,
                        score,
                        object_name: String::new(),
                        sqlstate: String::new(),
                        redacted_message: String::new(),
                        retry_hint: 0,
                    },
                )));
            }
            ApplyOutcome::Silent | ApplyOutcome::Hold => {}
            ApplyOutcome::Flood(count) => {
                let ack = worker_response(WireResponse::AssignmentAck(pb::worker::AssignmentAck {
                    assignment_version: assign.assignment_version,
                    scope_id: assign.scope_id,
                    task_ids: assign.task_ids_to_ack,
                }));
                for _ in 0..count {
                    let _ = out.try_send(ack.clone());
                }
            }
        }
    }

    async fn drop_scope(&mut self, scope: ScopeId, out: ResponseSender) {
        let mut state = self.state.lock().unwrap();
        state.last_responses = Some(out);
        state.drop_scopes.push(scope);
    }

    async fn reset_scope(&mut self, scope: ScopeId, out: ResponseSender) {
        {
            let mut state = self.state.lock().unwrap();
            state.last_responses = Some(out.clone());
            state.reset_scopes.push(scope);
        }
        let _ = out.try_send(worker_response(WireResponse::ScopeResetAck(
            pb::worker::ScopeResetAck {
                scope_id: scope.get(),
                root_error: None,
            },
        )));
    }
}

/// Serve `server` over one fresh `tokio::io::duplex` pipe and dial it,
/// returning the client `Channel`. Public so a test can dial a
/// hand-written `StairWorker` impl directly (bypassing
/// `WorkerControlService` entirely) — e.g. a misbehaving fake server for
/// `client_rejects_non_init_ack_first_response`.
pub async fn duplex_channel<S>(server: StairWorkerServer<S>) -> Result<Channel, ConnectError>
where
    S: StairWorker,
{
    let (client_io, server_io) = tokio::io::duplex(DUPLEX_BUFFER);

    tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(server)
            .serve_with_incoming(tokio_stream::once(Ok::<_, std::io::Error>(server_io)))
            .await;
    });

    let mut client_io = Some(client_io);
    let connector = tower::service_fn(move |_: Uri| {
        let io = client_io.take();
        async move {
            io.map(hyper_util::rt::TokioIo::new)
                .ok_or_else(|| std::io::Error::other("duplex connector already used"))
        }
    });

    Endpoint::from_static("http://duplex")
        .connect_with_connector(connector)
        .await
        .map_err(ConnectError::from)
}

/// A long-lived fake `stair-worker` process: one `WorkerControlService<H>`
/// (and so one `WorkerSessionState`) that `connect()` can be dialed against
/// any number of times, each call opening a fresh duplex stream — exactly
/// what a real controller reconnecting to the same worker looks like.
pub struct DuplexWorker<H> {
    server: StairWorkerServer<WorkerControlService<H>>,
    max_decoding_message_size: usize,
}

impl<H: SessionHandler + Clone + Sync> DuplexWorker<H> {
    pub fn new(handler: H, max_decoding_message_size: usize) -> Self {
        let server = StairWorkerServer::new(WorkerControlService::new(handler))
            .max_decoding_message_size(max_decoding_message_size);
        Self {
            server,
            max_decoding_message_size,
        }
    }

    /// Dial a fresh duplex stream against this worker without performing
    /// the handshake — for tests driving a raw `StairWorkerClient`
    /// directly (e.g. to send a non-`Init` first message).
    pub async fn channel(&self) -> Result<Channel, ConnectError> {
        duplex_channel(self.server.clone()).await
    }

    /// Dial a fresh stream and perform the handshake. Calling this more
    /// than once simulates a reconnect against the same worker process —
    /// the same `H` incarnation, a brand new `WorkerSession`.
    pub async fn connect(
        &self,
        init: pb::worker::Init,
    ) -> Result<
        (
            crate::client::ControlStreamSender,
            crate::client::ControlStreamResponses,
            pb::worker::InitAck,
        ),
        ConnectError,
    > {
        let channel = self.channel().await?;
        crate::client::open_control_stream_over_channel(
            channel,
            self.max_decoding_message_size,
            init,
        )
        .await
    }
}
