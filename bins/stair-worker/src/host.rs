// SPDX-License-Identifier: Apache-2.0
//! Task host loop, `Link`, and stream lifecycle (`PHASE1_P1.5_WORKER_HOST.md` §4.3 / §10).

use std::time::Duration;

use futures::stream::{FuturesUnordered, StreamExt};
use stair_control::pb;
use stair_control::pb::worker::worker_control_request::Request as WireRequest;
use stair_control::session::{
    Continue, ResponseSender, SessionExit, WorkerSession, WorkerSessionState,
};
use stair_rt::CancellationToken;
use tokio::sync::{mpsc, oneshot};
use tokio::task::AbortHandle;
use tokio::time::timeout;
use tonic::Status;
use tonic::Streaming;

use crate::config::HostConfig;
use crate::core::HostCore;
use crate::slot::StopFuture;
use crate::task::{TaskEvent, TaskFactory, TaskTelemetry};

/// The reset window when a newer leader takes over (P13.11 D7).
const TAKEOVER_GRACE: Duration = Duration::from_secs(5);

/// Handler → host: a new control stream (unbounded).
pub enum HostOp {
    /// Thin tonic handler hands the stream halves here and returns immediately.
    NewControlStream {
        /// First message (already asserted to be `Init`).
        init: pb::worker::Init,
        /// Remaining request stream.
        requests: Streaming<pb::worker::WorkerControlRequest>,
        /// Worker → controller responses.
        responses: ResponseSender,
        /// Protocol-terminal `Status` after the response channel closes.
        status: oneshot::Sender<Status>,
    },
}

#[expect(
    clippy::large_enum_variant,
    reason = "core moves through Link by value (H1); boxing would hide that"
)]
enum Link<F: TaskFactory> {
    Idle {
        core: HostCore<F>,
    },
    Streaming {
        session: WorkerSession<HostCore<F>>,
        requests: Streaming<pb::worker::WorkerControlRequest>,
        status: Option<oneshot::Sender<Status>>,
    },
}

/// Process-lived owner loop. [`TaskHost::run`] is the only public host entry.
///
/// Owns `stopping` outright — it is never handed into [`HostCore`], even
/// across a reset (H1). `HostCore::begin_reset` / `begin_shutdown` only
/// cancel slots and describe what to join; this type does the joining.
pub struct TaskHost<F: TaskFactory> {
    link: Option<Link<F>>,
    stopping: FuturesUnordered<StopFuture>,
    ops_rx: mpsc::UnboundedReceiver<HostOp>,
    events_rx: mpsc::UnboundedReceiver<TaskEvent>,
    telemetry_rx: mpsc::Receiver<TaskTelemetry>,
    root: CancellationToken,
    session_state: WorkerSessionState,
    /// Highest `term_seq` accepted; 0 until a leader sends one.
    term_seq: u64,
    cfg: HostConfig,
}

impl<F: TaskFactory> TaskHost<F> {
    /// Channels, empty core, and the thin tonic service. Host is idle until
    /// [`run`](Self::run).
    pub fn boot(
        factory: F,
        cfg: HostConfig,
        root: CancellationToken,
    ) -> (
        Self,
        mpsc::UnboundedSender<HostOp>,
        crate::service::StairWorkerService,
    ) {
        let (ops_tx, ops_rx) = mpsc::unbounded_channel();
        let (events_tx, events_rx) = mpsc::unbounded_channel();
        let (telemetry_tx, telemetry_rx) = mpsc::channel(cfg.telemetry_capacity);
        let core = HostCore::new(factory, cfg.clone(), events_tx, telemetry_tx, root.clone());
        let host = Self::new(core, ops_rx, events_rx, telemetry_rx, root, cfg);
        let service = crate::service::StairWorkerService::new(ops_tx.clone());
        (host, ops_tx, service)
    }

    /// Construct an idle host. The caller spawns [`run`](Self::run).
    pub(crate) fn new(
        core: HostCore<F>,
        ops_rx: mpsc::UnboundedReceiver<HostOp>,
        events_rx: mpsc::UnboundedReceiver<TaskEvent>,
        telemetry_rx: mpsc::Receiver<TaskTelemetry>,
        root: CancellationToken,
        cfg: HostConfig,
    ) -> Self {
        Self {
            link: Some(Link::Idle { core }),
            stopping: FuturesUnordered::new(),
            ops_rx,
            events_rx,
            telemetry_rx,
            root,
            session_state: WorkerSessionState::new(),
            term_seq: 0,
            cfg,
        }
    }

    fn core_mut(&mut self) -> &mut HostCore<F> {
        match self.link.as_mut().expect("link") {
            Link::Idle { core } => core,
            Link::Streaming { session, .. } => session.handler_mut(),
        }
    }

    fn is_streaming(&self) -> bool {
        matches!(self.link, Some(Link::Streaming { .. }))
    }

    fn flush_stops(&mut self) {
        let stops = self.core_mut().take_outbox();
        self.stopping.extend(stops);
    }

    /// Owner loop. Arm order is binding (`PHASE1_P1.5_WORKER_HOST.md` §4.3).
    pub async fn run(mut self) {
        loop {
            tokio::select! {
                biased;

                () = self.root.cancelled() => {
                    self.shutdown().await;
                    break;
                }

                Some(ev) = self.events_rx.recv() => {
                    self.core_mut().on_event(ev);
                    self.flush_stops();
                }

                Some((id, outcome)) = self.stopping.next(), if !self.stopping.is_empty() => {
                    self.core_mut().on_stopped(id, outcome);
                    self.flush_stops();
                }

                Some(op) = self.ops_rx.recv() => {
                    self.on_host_op(op).await;
                    if self.root.is_cancelled() {
                        self.shutdown().await;
                        break;
                    }
                }

                req = async {
                    match self.link.as_mut() {
                        Some(Link::Streaming { requests, .. }) => requests.message().await,
                        Some(Link::Idle { .. }) | None => std::future::pending().await,
                    }
                }, if self.is_streaming() => {
                    self.on_request(req).await;
                }

                Some(t) = self.telemetry_rx.recv() => {
                    self.core_mut().emit_progress(t);
                }
            }
        }
    }

    /// A new stream's `Init`: full reset (H3/D1), inline in this arm — cancel
    /// every slot, join `stopping` under one deadline, rebuild channels —
    /// and only then, if the process is not already shutting down, hand
    /// `Init` to a fresh session so it can send `InitAck`. `stopping` is
    /// never handed to `HostCore`; the join happens here, on the host's own
    /// set (H1), which is why a pre-existing scope-level stop already in
    /// `self.stopping` folds into the same deadline for free.
    async fn on_host_op(&mut self, op: HostOp) {
        let HostOp::NewControlStream {
            init,
            requests,
            responses,
            status,
        } = op;

        // P13.11 D6: an older leader cannot take the worker back. Only its stream ends; the
        // current one and every task stay. 0 is a controller that sends no epoch.
        if init.term_seq != 0 && init.term_seq < self.term_seq {
            drop(responses);
            let _ = status.send(Status::failed_precondition(
                "a newer controller already leads this worker",
            ));
            return;
        }
        let takeover = self.term_seq != 0 && init.term_seq > self.term_seq;
        self.term_seq = self.term_seq.max(init.term_seq);

        let mut core = match self.link.take().expect("link") {
            Link::Idle { core } => core,
            Link::Streaming {
                session,
                status: old_status,
                ..
            } => {
                if let Some(tx) = old_status {
                    let _ = tx.send(Status::cancelled("replaced by a newer stream"));
                }
                session.into_handler()
            }
        };

        let grace = if takeover {
            self.cfg.reset_grace.min(TAKEOVER_GRACE)
        } else {
            self.cfg.reset_grace
        };
        let aborts = core.begin_reset(grace); // r1, r2 — sync, no awaits
        self.stopping.extend(core.take_outbox());
        drain(&mut self.stopping, grace, &aborts).await; // r3 — one deadline
        let (events_rx, telemetry_rx) = core.finish_reset(&init); // r4, r5
        self.events_rx = events_rx;
        self.telemetry_rx = telemetry_rx;

        if self.root.is_cancelled() {
            // H3 epilogue: the reset already did the only work a root
            // cancel needs done. InitAck is simply never sent.
            self.link = Some(Link::Idle { core });
            return;
        }

        let mut session = WorkerSession::new(core, responses.clone(), self.session_state.clone());
        let init_req = pb::worker::WorkerControlRequest {
            request: Some(WireRequest::Init(init)),
        };
        // `session.handle` awaits `SessionHandler::reset`, which is now a
        // no-op assertion — the real reset already ran above.
        let handled = session.handle(init_req).await;

        match handled {
            Ok(Continue) => {
                session.handler_mut().attach_stream(responses);
                self.link = Some(Link::Streaming {
                    session,
                    requests,
                    status: Some(status),
                });
            }
            Err(exit) => {
                if let Some(s) = exit.into_status() {
                    let _ = status.send(s);
                }
                let mut core = session.into_handler();
                core.detach_stream();
                self.link = Some(Link::Idle { core });
            }
        }
    }

    async fn on_request(&mut self, req: Result<Option<pb::worker::WorkerControlRequest>, Status>) {
        match req {
            Ok(Some(msg)) => {
                let Link::Streaming { session, .. } = self.link.as_mut().expect("link") else {
                    return;
                };
                match session.handle(msg).await {
                    Ok(Continue) => {}
                    Err(exit) => self.go_idle(exit),
                }
            }
            Ok(None) => self.go_idle(SessionExit::StreamEnded),
            Err(_) => self.go_idle(SessionExit::StreamEnded),
        }
        self.flush_stops();
    }

    fn go_idle(&mut self, exit: SessionExit) {
        let link = self.link.take().expect("link");
        let (mut core, status) = match link {
            Link::Idle { core } => (core, None),
            Link::Streaming {
                session, status, ..
            } => (session.into_handler(), status),
        };
        core.detach_stream();
        if let Some(tx) = status
            && let Some(s) = exit.into_status()
        {
            let _ = tx.send(s);
        }
        self.link = Some(Link::Idle { core });
    }

    /// Same teardown as reset (H3), then — if the current stream is still
    /// live — `Shutdown`, then a bounded wait for the controller to see it.
    async fn shutdown(&mut self) {
        let grace = self.cfg.reset_grace;
        let aborts = self.core_mut().begin_shutdown(grace);
        self.flush_stops();
        drain(&mut self.stopping, grace, &aborts).await;

        let linger = self.cfg.shutdown_linger;
        if let Some(sender) = self.core_mut().stream() {
            self.core_mut().emit_shutdown();
            let _ = timeout(linger, sender.closed()).await;
            self.core_mut().detach_stream();
        }
    }
}

/// Join `stopping` to empty, bounded by `grace`; on expiry, abort every
/// outstanding slot and keep draining unbounded — join, never detach (H3:
/// one deadline for the whole worker, reset and shutdown alike).
async fn drain(
    stopping: &mut FuturesUnordered<StopFuture>,
    grace: Duration,
    aborts: &[AbortHandle],
) {
    let all = async { while stopping.next().await.is_some() {} };
    if timeout(grace, all).await.is_err() {
        for abort in aborts {
            abort.abort();
        }
        while stopping.next().await.is_some() {}
    }
}
