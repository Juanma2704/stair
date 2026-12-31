// SPDX-License-Identifier: Apache-2.0
//! Thin tonic `StairWorker` handler (`PHASE1_P1.5_WORKER_HOST.md` §10.1).
//! Owns nothing. Spawns nothing. Reset-before-`InitAck` is a response-stream
//! ordering constraint, not an RPC-handler-blocking one.

use std::pin::Pin;

use futures::Stream;
use futures::StreamExt;
use stair_control::pb;
use stair_control::pb::worker::stair_worker_server::StairWorker;
use stair_control::pb::worker::worker_control_request::Request as WireRequest;
use stair_control::session::{RESPONSE_CHANNEL_CAPACITY, ResponseSender};
use tokio::sync::{mpsc, oneshot};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};

use crate::host::HostOp;

/// Product tonic impl. The control crate's test-only second loop is not the
/// product path (P1.5 H1).
#[derive(Clone)]
pub struct StairWorkerService {
    ops_tx: mpsc::UnboundedSender<HostOp>,
}

impl StairWorkerService {
    /// Forward accepted streams to the process-lived host.
    pub fn new(ops_tx: mpsc::UnboundedSender<HostOp>) -> Self {
        Self { ops_tx }
    }
}

#[tonic::async_trait]
impl StairWorker for StairWorkerService {
    type ControlStreamStream =
        Pin<Box<dyn Stream<Item = Result<pb::worker::WorkerControlResponse, Status>> + Send>>;

    async fn control_stream(
        &self,
        request: Request<Streaming<pb::worker::WorkerControlRequest>>,
    ) -> Result<Response<Self::ControlStreamStream>, Status> {
        let mut requests = request.into_inner();
        let first = requests
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("empty control stream"))?;
        let init = match first.request {
            Some(WireRequest::Init(init)) => init,
            _ => {
                return Err(Status::invalid_argument(
                    "first request on a control stream must be Init",
                ));
            }
        };

        let (responses, resp_rx) = ResponseSender::channel(RESPONSE_CHANNEL_CAPACITY);
        let (status_tx, status_rx) = oneshot::channel();
        self.ops_tx
            .send(HostOp::NewControlStream {
                init,
                requests,
                responses,
                status: status_tx,
            })
            .map_err(|_| Status::unavailable("task host is gone"))?;

        let outbound = ReceiverStream::new(resp_rx).map(Ok);
        let tail = futures::stream::once(async move {
            match status_rx.await {
                Ok(status) => Some(Err(status)),
                Err(_) => None,
            }
        })
        .filter_map(|item| async move { item });

        Ok(Response::new(Box::pin(outbound.chain(tail))))
    }
}
