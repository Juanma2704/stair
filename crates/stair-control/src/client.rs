// SPDX-License-Identifier: Apache-2.0
//! Controller-facing client half of the control stream: endpoint settings,
//! the `Init`-first handshake, and the split sender / response handle
//! (`PHASE1_P1.1_WIRE_STAIR_CONTROL.md` §5, `rpc-client-stack.md` §1/§2).
//! The worker-side session (`WorkerControlService` / `WorkerSession`) is a
//! later ticket; nothing here serves `StairWorker`.

use std::time::Duration;

use futures::future::BoxFuture;
use tokio::sync::mpsc;
use tokio_stream::wrappers::UnboundedReceiverStream;

use crate::pb;
use crate::pb::worker::stair_worker_client::StairWorkerClient;
use crate::pb::worker::worker_control_request::Request as WireRequest;
use crate::pb::worker::worker_control_response::Response as WireResponse;

/// Explicit endpoint settings for one worker's control stream. Deliberately
/// **no `Default`** — every setting here is load-bearing
/// (`rpc-client-stack.md` §1, §6 "`!Default` to force explicit pool
/// sizing"), so callers construct this with a struct literal naming every
/// field rather than inheriting a default that quietly under-configures a
/// control stream.
#[derive(Debug, Clone)]
pub struct ConfiguredEndpoint {
    /// `http://host:port` — the worker's `StairWorker` listen address.
    pub uri: String,
    /// Control messages are small and latency-sensitive; Nagle's algorithm
    /// would add up to 40ms per assignment for no benefit.
    pub tcp_nodelay: bool,
    pub connect_timeout: Duration,
    /// tonic defaults to 4 MiB; a fat `AssignTasks` for a wide scope can
    /// exceed that. Set on **both** ends — the worker server sets its own
    /// limit when the server half lands (ticket 3).
    pub max_decoding_message_size: usize,
    /// HTTP/2 flow control defaults to 64 KiB, which throttles a busy bidi
    /// stream.
    pub initial_connection_window_size: u32,
}

impl ConfiguredEndpoint {
    fn to_tonic_endpoint(&self) -> Result<tonic::transport::Endpoint, ConnectError> {
        Ok(tonic::transport::Endpoint::from_shared(self.uri.clone())?
            .connect_timeout(self.connect_timeout)
            .tcp_nodelay(self.tcp_nodelay)
            .initial_connection_window_size(self.initial_connection_window_size))
    }
}

/// The controller→worker half of an open control stream: `Clone`, `&self`
/// sync send over an unbounded channel (rule 8 — the controller's
/// single-owner loop must never `.await` here).
#[derive(Clone)]
pub struct ControlStreamSender {
    tx: mpsc::UnboundedSender<pb::worker::WorkerControlRequest>,
}

impl ControlStreamSender {
    pub fn send(&self, req: pb::worker::WorkerControlRequest) -> Result<(), StreamClosed> {
        self.tx.send(req).map_err(|_| StreamClosed)
    }
}

/// The worker→controller half of an open control stream. Owned (not
/// `Clone`) — one reader per stream.
pub struct ControlStreamResponses {
    stream: tonic::Streaming<pb::worker::WorkerControlResponse>,
}

impl ControlStreamResponses {
    pub async fn next_response(
        &mut self,
    ) -> Result<pb::worker::WorkerControlResponse, ControlStreamError> {
        self.stream
            .message()
            .await?
            .ok_or(ControlStreamError::Ended)
    }
}

/// `ControlStreamSender::send`'s only failure: the worker's receiver (and
/// so the RPC) is gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("control stream sender closed")]
pub struct StreamClosed;

/// Errors from `ControlStreamResponses::next_response`, surfaced only after
/// a successful handshake — `open_control_stream`'s send is sync and
/// infallible-until-closed, so there is no send-while-monitoring path here.
#[derive(Debug, thiserror::Error)]
pub enum ControlStreamError {
    #[error("control stream ended")]
    Ended,
    #[error("control stream rpc failed: {0}")]
    Rpc(#[from] tonic::Status),
}

/// Errors from `open_control_stream` / `reconnect_future`.
#[derive(Debug, thiserror::Error)]
pub enum ConnectError {
    #[error("failed to connect control stream: {0}")]
    Transport(#[from] tonic::transport::Error),
    #[error("control stream rpc failed: {0}")]
    Rpc(#[from] tonic::Status),
    #[error("worker receiver closed before Init could be queued")]
    StreamClosed,
    #[error("control stream ended before the first response (expected InitAck)")]
    NoFirstResponse,
    #[error("first control-stream response was not InitAck: {0:?}")]
    UnexpectedFirstResponse(Box<pb::worker::WorkerControlResponse>),
}

/// Dial `endpoint`, then perform the handshake (rule 1/2).
pub async fn open_control_stream(
    endpoint: ConfiguredEndpoint,
    init: pb::worker::Init,
) -> Result<
    (
        ControlStreamSender,
        ControlStreamResponses,
        pb::worker::InitAck,
    ),
    ConnectError,
> {
    let channel = endpoint.to_tonic_endpoint()?.connect().await?;
    handshake(channel, endpoint.max_decoding_message_size, init).await
}

/// Test-only: perform the handshake over an already-established `Channel`
/// — e.g. one dialed via `Endpoint::connect_with_connector` against an
/// in-memory `tokio::io::duplex` transport (`testing.rs`'s fake-worker
/// harness). Reused by tests that need to observe the client's own
/// handshake assertions (rule 1) against a misbehaving fake server, where
/// `open_control_stream`'s real-socket `connect()` doesn't apply.
#[cfg(feature = "test-util")]
pub async fn open_control_stream_over_channel(
    channel: tonic::transport::Channel,
    max_decoding_message_size: usize,
    init: pb::worker::Init,
) -> Result<
    (
        ControlStreamSender,
        ControlStreamResponses,
        pb::worker::InitAck,
    ),
    ConnectError,
> {
    handshake(channel, max_decoding_message_size, init).await
}

/// Queue `init` before opening the RPC (the server blocks its first
/// `try_next()` until something is queued — `rpc-client-stack.md` §2), then
/// assert the first response is `InitAck` (rule 1).
async fn handshake(
    channel: tonic::transport::Channel,
    max_decoding_message_size: usize,
    init: pb::worker::Init,
) -> Result<
    (
        ControlStreamSender,
        ControlStreamResponses,
        pb::worker::InitAck,
    ),
    ConnectError,
> {
    let mut client =
        StairWorkerClient::new(channel).max_decoding_message_size(max_decoding_message_size);

    let (tx, rx) = mpsc::unbounded_channel();
    tx.send(pb::worker::WorkerControlRequest {
        request: Some(WireRequest::Init(init)),
    })
    .map_err(|_| ConnectError::StreamClosed)?;

    let response = client
        .control_stream(UnboundedReceiverStream::new(rx))
        .await?;
    let mut responses = response.into_inner();

    let first = responses
        .message()
        .await?
        .ok_or(ConnectError::NoFirstResponse)?;
    let init_ack = match first.response {
        Some(WireResponse::InitAck(ack)) => ack,
        _ => return Err(ConnectError::UnexpectedFirstResponse(Box::new(first))),
    };

    Ok((
        ControlStreamSender { tx },
        ControlStreamResponses { stream: responses },
        init_ack,
    ))
}

/// `open_control_stream`, boxed as a `'static` future shaped to be stored in
/// a controller worker-state enum — no detached task, no lock
/// (`meta-controller-anatomy.md` §3, `barrier/rpc.rs:170-176,305-315`). The
/// caller drives the `backoff` iterator and retries this between attempts.
pub fn reconnect_future(
    endpoint: ConfiguredEndpoint,
    init: pb::worker::Init,
) -> BoxFuture<
    'static,
    Result<
        (
            ControlStreamSender,
            ControlStreamResponses,
            pb::worker::InitAck,
        ),
        ConnectError,
    >,
> {
    Box::pin(open_control_stream(endpoint, init))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn endpoint() -> ConfiguredEndpoint {
        ConfiguredEndpoint {
            uri: "http://127.0.0.1:50051".to_string(),
            tcp_nodelay: true,
            connect_timeout: Duration::from_secs(5),
            max_decoding_message_size: 64 * 1024 * 1024,
            initial_connection_window_size: 1 << 20,
        }
    }

    #[test]
    fn to_tonic_endpoint_accepts_a_valid_uri() {
        assert!(endpoint().to_tonic_endpoint().is_ok());
    }

    #[tokio::test]
    async fn sender_reports_stream_closed_once_the_receiver_is_dropped() {
        let (tx, rx) = mpsc::unbounded_channel();
        drop(rx);
        let sender = ControlStreamSender { tx };

        let err = sender
            .send(pb::worker::WorkerControlRequest { request: None })
            .unwrap_err();

        assert_eq!(err, StreamClosed);
    }
}
