// SPDX-License-Identifier: Apache-2.0
//! `WorkerControlService<H>` — the generated `StairWorker` tonic server,
//! wiring one `WorkerSession<H>` per accepted stream
//! (`PHASE1_P1.1_WIRE_STAIR_CONTROL.md` §5 "Worker side"). This is a
//! ready-to-use transport for `WorkerSession` (this crate's own tests, and
//! ticket 4's fake-worker matrix); a real task host instead folds
//! `WorkerSession::handle` into its own `select!`
//! (`worker-task-host-anatomy.md` §1) and never uses this type.

use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};

use crate::pb;
use crate::session::{
    Continue, RESPONSE_CHANNEL_CAPACITY, ResponseSender, SessionHandler, WorkerSession,
    WorkerSessionState,
};

/// Buffer between the per-stream driver task and tonic's outbound
/// `Streaming` — independent of the domain response channel's capacity
/// (`RESPONSE_CHANNEL_CAPACITY`, rule 8); this one only shuttles
/// already-produced values onto the wire.
const OUTBOUND_BUFFER: usize = 16;

/// Implements the generated `StairWorker` server trait: hands each
/// accepted stream a fresh `WorkerSession<H>` against shared cross-stream
/// fencing state (`WorkerSessionState`). `H` must be cheaply `Clone` —
/// typically an `Arc`-backed handle — because whatever it owns must survive
/// a dropped stream (rule 6): a new stream gets its own `WorkerSession`
/// wrapper, but the same `H` incarnation.
pub struct WorkerControlService<H> {
    handler: H,
    state: WorkerSessionState,
}

impl<H: SessionHandler + Clone> WorkerControlService<H> {
    pub fn new(handler: H) -> Self {
        Self {
            handler,
            state: WorkerSessionState::new(),
        }
    }
}

// tonic dispatches concurrent RPCs via `&self`, so this impl — unlike
// `SessionHandler` itself — needs `H: Sync`. `FakeHandler` (this crate's
// only `H`) is `Arc<Mutex<_>>`-backed and already satisfies it.
#[tonic::async_trait]
impl<H: SessionHandler + Clone + Sync> pb::worker::stair_worker_server::StairWorker
    for WorkerControlService<H>
{
    type ControlStreamStream = ReceiverStream<Result<pb::worker::WorkerControlResponse, Status>>;

    async fn control_stream(
        &self,
        request: Request<Streaming<pb::worker::WorkerControlRequest>>,
    ) -> Result<Response<Self::ControlStreamStream>, Status> {
        let mut requests = request.into_inner();
        let (responses, mut raw_rx) = ResponseSender::channel(RESPONSE_CHANNEL_CAPACITY);
        let mut session = WorkerSession::new(self.handler.clone(), responses, self.state.clone());

        let (out_tx, out_rx) = mpsc::channel(OUTBOUND_BUFFER);

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    resp = raw_rx.recv() => {
                        let Some(resp) = resp else { break };
                        if out_tx.send(Ok(resp)).await.is_err() {
                            break;
                        }
                    }
                    msg = requests.message() => {
                        match msg {
                            Ok(Some(req)) => match session.handle(req).await {
                                Ok(Continue) => {}
                                Err(exit) => {
                                    if let Some(status) = exit.into_status() {
                                        let _ = out_tx.send(Err(status)).await;
                                    }
                                    break;
                                }
                            },
                            Ok(None) => break, // StreamEnded — routine, no reset (rule 6)
                            Err(status) => {
                                let _ = out_tx.send(Err(status)).await;
                                break;
                            }
                        }
                    }
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(out_rx)))
    }
}
