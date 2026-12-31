// SPDX-License-Identifier: Apache-2.0
//! Worker-side session mechanics: cross-stream fencing (`WorkerSessionState`)
//! and the step-wise `WorkerSession<H>` a host folds into its own `select!`
//! (`PHASE1_P1.1_WIRE_STAIR_CONTROL.md` §4 rules 1-11, §5 "Worker side";
//! `worker-task-host-anatomy.md` §1 "P1.1 is consumed, not redesigned").
//! `WorkerSession` never owns a `run()` loop — `handle` processes one
//! request and returns; `service.rs` provides a ready-to-use tonic driver
//! for this crate's own tests, but a real task host drives `handle`
//! directly from its own loop instead.

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::mpsc;

use crate::ids::{AssignmentVersion, ScopeId, TermId};
use crate::pb;
use crate::pb::worker::worker_control_request::Request as WireRequest;
use crate::pb::worker::worker_control_response::Response as WireResponse;

/// Bounded worker -> controller response channel capacity (rule 8 —
/// deliberately not unbounded, unlike the controller -> worker direction in
/// `client.rs`). A session that cannot drain faster than this is unhealthy
/// and gets torn down (`ResponseChannelFull`), never buffered further.
pub const RESPONSE_CHANNEL_CAPACITY: usize = 64;

/// `ResponseSender::try_send` failed: the channel is full or its receiver
/// is gone. `WorkerSession` treats either as a dead session (rule 8),
/// never blocking to find out which.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("control-stream response channel is full")]
pub struct ResponseChannelFull;

/// The worker -> controller half of an open control stream: `Clone`,
/// non-blocking `try_send`. A failed send poisons every clone of this
/// sender (rule 8) — `WorkerSession` checks that poison flag after every
/// `SessionHandler` call it handed a clone to, so a handler that emits
/// asynchronously (outside the call that produced it) still ends the
/// session on its next `handle()`.
#[derive(Debug, Clone)]
pub struct ResponseSender {
    tx: mpsc::Sender<pb::worker::WorkerControlResponse>,
    full: Arc<AtomicBool>,
}

impl ResponseSender {
    pub fn channel(capacity: usize) -> (Self, mpsc::Receiver<pb::worker::WorkerControlResponse>) {
        let (tx, rx) = mpsc::channel(capacity);
        (
            Self {
                tx,
                full: Arc::new(AtomicBool::new(false)),
            },
            rx,
        )
    }

    pub fn try_send(
        &self,
        resp: pb::worker::WorkerControlResponse,
    ) -> Result<(), ResponseChannelFull> {
        self.tx.try_send(resp).map_err(|_| {
            self.full.store(true, Ordering::Relaxed);
            ResponseChannelFull
        })
    }

    fn is_poisoned(&self) -> bool {
        self.full.load(Ordering::Relaxed)
    }

    /// Resolves once the receiving side is gone — the primitive rule 9's
    /// graceful `Shutdown` is built on (`sender.closed().await`,
    /// `streaming-control-stream.md` §2): send `Shutdown`, then await this
    /// so the worker knows the controller saw it before tearing down.
    pub async fn closed(&self) {
        self.tx.closed().await;
    }
}

/// Cross-stream fencing state: which `term_id` currently owns this worker's
/// session, shared (cloned) across every `WorkerSession` a
/// `WorkerControlService` constructs over its lifetime. Everything else —
/// `last_applied`, pending acks — is per-stream and lives on `WorkerSession`
/// itself, cleared on every `Init` (rule 2), not here.
#[derive(Debug, Clone, Default)]
pub struct WorkerSessionState {
    pinned_term: Arc<Mutex<Option<TermId>>>,
}

impl WorkerSessionState {
    pub fn new() -> Self {
        Self::default()
    }

    /// A new stream's `Init` always wins (rule 3, option A / last-Init-wins)
    /// — unconditional, regardless of what was previously pinned.
    fn pin(&self, term: TermId) {
        *self.pinned_term.lock().unwrap() = Some(term);
    }

    /// Whether `term` is still the pinned incarnation — false once a later
    /// stream's `Init` has pinned a different one.
    fn is_current(&self, term: &TermId) -> bool {
        self.pinned_term.lock().unwrap().as_ref() == Some(term)
    }
}

/// Why a `WorkerSession` stopped processing requests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionExit {
    /// The request stream ended (peer closed or errored) — routine.
    /// `SessionHandler::reset` is deliberately **not** called (rule 6):
    /// whatever the handler owns keeps running until the next `Init`.
    /// Never produced by `WorkerSession::handle` itself — a driver loop
    /// (e.g. `service.rs`) reports this once the request stream is
    /// exhausted.
    StreamEnded,
    /// Either the very first message of a stream was not `Init`, or a
    /// second `Init` carrying the **same** `term_id` arrived on an
    /// already-initialized stream (rule 1 — `Init` must be first, and must
    /// not repeat).
    NotInitFirst,
    /// A request arrived whose session no longer holds the winning
    /// `term_id` — either a mid-stream `Init` carrying a **different**
    /// term, or any request after a newer stream's `Init` has since pinned
    /// a different term (rule 3). The handler is left untouched.
    TermMismatch,
    /// The bounded worker -> controller response channel is full (or its
    /// receiver is gone); treated as a dead session (rule 8).
    ResponseChannelFull,
}

impl SessionExit {
    /// `None` for the routine `StreamEnded` case: nothing to report, the
    /// response stream just ends. The other variants are protocol /
    /// backpressure violations, surfaced as a terminal `Status`.
    pub fn into_status(self) -> Option<tonic::Status> {
        match self {
            SessionExit::StreamEnded => None,
            SessionExit::NotInitFirst => Some(tonic::Status::invalid_argument(
                "first request on a control stream must be Init, and Init must not repeat",
            )),
            SessionExit::TermMismatch => Some(tonic::Status::failed_precondition(
                "term_id no longer matches this worker's pinned session",
            )),
            SessionExit::ResponseChannelFull => Some(tonic::Status::resource_exhausted(
                "control-stream response channel is full",
            )),
        }
    }
}

/// Marker returned by `WorkerSession::handle` meaning "keep polling": the
/// request was processed, or intentionally dropped (e.g. a stale
/// `assignment_version`), and the stream stays open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Continue;

/// Application hook for the things a session delegates: full reset,
/// applying an already-fenced `AssignTasks` diff, the two scope-lifecycle
/// messages. `WorkerSession` owns
/// the wire-level bookkeeping (fencing, `Init`/`InitAck`); everything
/// domain-specific — the task map, `AssignmentAck` timing, `ScopeFailure`,
/// oneshot completion — is the handler's job (`worker-task-contract.md`
/// §2/§4). Not implemented by this crate: P1.1 stops at the trait.
///
/// # Unimplemented methods
///
/// Until a method has real behavior, its body **must** be [`todo!`] — never
/// a silent no-op that looks finished. Defaults below already panic that
/// way so an incomplete `impl SessionHandler` cannot succeed quietly.
/// Override with real work when building the task host; test doubles
/// (`FakeHandler`) may implement for real and are unaffected.
pub trait SessionHandler: Send + 'static {
    /// Full reset for a new stream's `Init`, awaited before `InitAck`
    /// (rule 2). Never called for a dropped stream (rule 6).
    fn reset(&mut self, init: &pb::worker::Init) -> impl Future<Output = ()> + Send {
        let _ = init;
        async { todo!("SessionHandler::reset — implement for the task host") }
    }

    /// Apply an already-fenced `AssignTasks` — `WorkerSession` has already
    /// dropped stale/equal versions before calling this. Emit
    /// `AssignmentAck` via `out` once every acked id has started
    /// (`worker-task-contract.md` §4); timing is the handler's call.
    fn apply(
        &mut self,
        assign: pb::worker::AssignTasks,
        out: ResponseSender,
    ) -> impl Future<Output = ()> + Send {
        let _ = (assign, out);
        async { todo!("SessionHandler::apply — implement for the task host") }
    }

    /// `scope`'s fence is already cleared by `WorkerSession` (rule 10).
    fn drop_scope(
        &mut self,
        scope: ScopeId,
        out: ResponseSender,
    ) -> impl Future<Output = ()> + Send {
        let _ = (scope, out);
        async { todo!("SessionHandler::drop_scope — implement for the task host") }
    }

    /// `scope`'s fence is already cleared by `WorkerSession` (rule 10);
    /// emit `ScopeResetAck` via `out` once torn down.
    fn reset_scope(
        &mut self,
        scope: ScopeId,
        out: ResponseSender,
    ) -> impl Future<Output = ()> + Send {
        let _ = (scope, out);
        async { todo!("SessionHandler::reset_scope — implement for the task host") }
    }
}

fn response(resp: WireResponse) -> pb::worker::WorkerControlResponse {
    pb::worker::WorkerControlResponse {
        response: Some(resp),
    }
}

/// One stream's session: fencing bookkeeping (`term_id`, per-scope
/// `last_applied`) plus the `SessionHandler` it delegates to. Step-wise —
/// `handle` processes one request and returns; nothing here owns a loop.
pub struct WorkerSession<H> {
    handler: H,
    responses: ResponseSender,
    state: WorkerSessionState,
    term_id: Option<TermId>,
    config_epoch: Option<u64>,
    last_applied: HashMap<ScopeId, AssignmentVersion>,
}

impl<H> WorkerSession<H> {
    /// Borrow the application handler while the session is live (P1.5 host
    /// loop arms that must reach `HostCore` during a stream).
    pub fn handler_mut(&mut self) -> &mut H {
        &mut self.handler
    }

    /// Recover the handler when the stream ends so it survives session churn
    /// (P1.5 `Link`: core moves by value, no `Arc`).
    pub fn into_handler(self) -> H {
        self.handler
    }
}

impl<H: SessionHandler> WorkerSession<H> {
    pub fn new(handler: H, responses: ResponseSender, state: WorkerSessionState) -> Self {
        Self {
            handler,
            responses,
            state,
            term_id: None,
            config_epoch: None,
            last_applied: HashMap::new(),
        }
    }

    /// `config_epoch` from the last processed `Init` — carried and stored,
    /// not enforced in P1.1 (rule 11).
    pub fn config_epoch(&self) -> Option<u64> {
        self.config_epoch
    }

    /// Process one request. Never blocks past a single `SessionHandler`
    /// call; the caller (a driver loop, or a host's own `select!`) supplies
    /// the next request.
    pub async fn handle(
        &mut self,
        req: pb::worker::WorkerControlRequest,
    ) -> Result<Continue, SessionExit> {
        let Some(request) = req.request else {
            return Err(SessionExit::NotInitFirst);
        };

        if self.term_id.is_none() {
            return match request {
                WireRequest::Init(init) => self.handle_init(init).await,
                _ => Err(SessionExit::NotInitFirst),
            };
        }

        self.handle_open(request).await
    }

    async fn handle_init(&mut self, init: pb::worker::Init) -> Result<Continue, SessionExit> {
        let term = TermId::new(init.term_id.clone());

        // Rule 3: a new stream's Init always wins, unconditionally.
        self.state.pin(term.clone());

        // Rule 2: reset — and so whatever the handler owns — completes
        // before InitAck, and clears this session's own fencing state.
        self.handler.reset(&init).await;
        self.last_applied.clear();

        self.term_id = Some(term);
        self.config_epoch = Some(init.config_epoch); // rule 11: stored, not enforced

        self.responses
            .try_send(response(WireResponse::InitAck(pb::worker::InitAck {})))
            .map_err(|_| SessionExit::ResponseChannelFull)?;

        Ok(Continue)
    }

    /// A second `Init` on an already-initialized stream. Same term ⇒ a
    /// rejected duplicate (`NotInitFirst`); different term ⇒ an attempt to
    /// win without opening a new stream, which rule 3 does not permit
    /// (`TermMismatch`). Never resets — the handler is untouched either way.
    fn handle_reinit(&self, init: pb::worker::Init) -> Result<Continue, SessionExit> {
        let incoming = TermId::new(init.term_id);

        if self.term_id.as_ref() == Some(&incoming) {
            Err(SessionExit::NotInitFirst)
        } else {
            Err(SessionExit::TermMismatch)
        }
    }

    async fn handle_open(&mut self, request: WireRequest) -> Result<Continue, SessionExit> {
        let term = self.term_id.clone().expect("checked by handle()");

        // A newer stream may have since pinned a different term (rule 3):
        // this stream is fenced out, whatever it sends.
        if !self.state.is_current(&term) {
            return Err(SessionExit::TermMismatch);
        }

        match request {
            WireRequest::Init(init) => self.handle_reinit(init),
            WireRequest::AssignTasks(assign) => self.apply(assign).await,
            WireRequest::DropScope(drop) => self.drop_scope(drop).await,
            WireRequest::ResetScope(reset) => self.reset_scope(reset).await,
        }
    }

    async fn apply(&mut self, assign: pb::worker::AssignTasks) -> Result<Continue, SessionExit> {
        let scope = ScopeId::new(assign.scope_id);
        let version = AssignmentVersion::new(assign.assignment_version);

        // Rule 4: version <= last_applied[scope] is dropped — no ack, no
        // error, and the handler never sees it.
        if self
            .last_applied
            .get(&scope)
            .is_some_and(|&last| version <= last)
        {
            return Ok(Continue);
        }

        self.last_applied.insert(scope, version);
        self.handler.apply(assign, self.responses.clone()).await;
        self.after_handler_call()
    }

    async fn drop_scope(&mut self, drop: pb::worker::DropScope) -> Result<Continue, SessionExit> {
        let scope = ScopeId::new(drop.scope_id);
        self.last_applied.remove(&scope); // rule 10: DropScope clears its fence
        self.handler.drop_scope(scope, self.responses.clone()).await;
        self.after_handler_call()
    }

    async fn reset_scope(
        &mut self,
        reset: pb::worker::ResetScope,
    ) -> Result<Continue, SessionExit> {
        let scope = ScopeId::new(reset.scope_id);
        self.last_applied.remove(&scope); // rule 10: clears last_applied[scope]
        self.handler
            .reset_scope(scope, self.responses.clone())
            .await;
        self.after_handler_call()
    }

    fn after_handler_call(&self) -> Result<Continue, SessionExit> {
        if self.responses.is_poisoned() {
            Err(SessionExit::ResponseChannelFull)
        } else {
            Ok(Continue)
        }
    }
}

#[cfg(test)]
#[path = "session_tests.rs"]
mod tests;
