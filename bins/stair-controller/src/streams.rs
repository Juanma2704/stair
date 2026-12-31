// SPDX-License-Identifier: Apache-2.0
//! Control-stream ownership (`PHASE1_P1.3_CONTROLLER.md` §6).
//!
//! [`ControlStreamManager`] is a by-value field of the reconcile loop — no
//! `Arc`/mutex. Reconnect is a future stored in [`ConnState`], polled before
//! response streams so the push path never observes a mid-poll flip. This module
//! never touches the registry: stream break ≠ membership expiry.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use rand::SeedableRng;
use rand::rngs::SmallRng;
use stair_control::pb;
use stair_control::{
    AssignmentVersion, ConfiguredEndpoint, ConnectError, ControlStreamResponses,
    ControlStreamSender, ScopeId, TaskId, TermId, WorkerId, backoff, open_control_stream,
};

use crate::planner::ScopePlan;
use crate::registry::WorkerRow;

/// Control messages are latency-sensitive; Nagle would add up to ~40ms per assign.
const TCP_NODELAY: bool = true;
/// Handshake budget before the backoff iterator decides the next try.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Wide `AssignTasks` can exceed tonic's 4 MiB default.
const MAX_DECODING_MESSAGE_SIZE: usize = 64 * 1024 * 1024;
/// HTTP/2 window: default 64 KiB throttles a busy bidi stream.
const INITIAL_CONNECTION_WINDOW_SIZE: u32 = 1 << 20;
/// Cap reconnect re-schedules per poll so a never-Pending connect cannot spin.
const MAX_RETRIES_PER_POLL: usize = 16;

/// A freshly handshaken control stream.
type Session = (
    ControlStreamSender,
    ControlStreamResponses,
    pb::worker::InitAck,
);

/// A dial in flight: sleep out the backoff, then handshake.
type Connecting = Pin<Box<dyn Future<Output = Result<Session, ConnectError>> + Send>>;

/// Backoff schedule for one connection. Type-erased because the initial-connect
/// and reconnect policies are different iterators over different `Rng`s.
type Backoff = Box<dyn Iterator<Item = Duration> + Send>;

/// Facts from [`ControlStreamManager::next_event`] (not errors — loop reacts to each).
#[derive(Debug)]
pub enum StreamEvent {
    /// Session opened (first connect or reconnect); next pass re-pushes the full set.
    Connected(WorkerId),
    /// Message on an open session.
    Response(WorkerId, pb::worker::WorkerControlResponse),
    /// Session broke; reconnect already scheduled. Membership untouched.
    Reconnecting(WorkerId),
    /// Initial-connect budget exhausted; row stays until TTL / re-activate.
    Unreachable(WorkerId),
}

/// One worker's connection: where to dial it, what to say on `Init`, how
/// patiently to retry, and the per-worker assignment counter.
struct WorkerConn {
    endpoint: ConfiguredEndpoint,
    init: pb::worker::Init,
    backoff: Backoff,
    /// Monotonic **across sessions**: the controller never rewinds it. Reconnect
    /// works because the worker's reset cleared its fence, not because a version
    /// is reused (§7.2).
    next_version: AssignmentVersion,
    state: ConnState,
}

enum ConnState {
    Connected {
        sender: ControlStreamSender,
        /// Boxed: a `tonic::Streaming` dwarfs every other field, and a
        /// reconnecting worker would otherwise pay for it too.
        responses: Box<ControlStreamResponses>,
    },
    Reconnecting(Connecting),
}

/// Every open control stream, owned by the reconcile loop (§6).
#[derive(Default)]
pub struct ControlStreamManager {
    workers: BTreeMap<WorkerId, WorkerConn>,
}

impl ControlStreamManager {
    /// An empty manager. Workers arrive via [`dial`](Self::dial).
    pub fn new() -> Self {
        Self::default()
    }

    /// Start (or restart) a connection to `row`, stamping `term`, `term_seq`
    /// and `config_epoch` into its `Init`.
    ///
    /// Replaces any existing connection: the only callers are
    /// `WorkerEvent::Activated` and the recovery bracket, and both mean "the
    /// stream I might be holding is stale". The assignment counter survives the
    /// replacement so versions never rewind for a worker id.
    pub fn dial(&mut self, row: &WorkerRow, term: &TermId, term_seq: u64, config_epoch: u64) {
        let endpoint = endpoint_for(row);
        let init = pb::worker::Init {
            term_id: term.as_str().to_owned(),
            worker_id: row.worker_id.get(),
            config_epoch,
            term_seq,
        };
        let next_version = self
            .workers
            .get(&row.worker_id)
            .map_or(AssignmentVersion::new(0), |conn| conn.next_version);

        tracing::info!(
            worker_id = row.worker_id.get(),
            host = %row.host,
            term = %term,
            "dialing worker control stream",
        );
        self.workers.insert(
            row.worker_id,
            WorkerConn {
                // The first attempt is immediate; the budget only spaces retries.
                state: connecting(&endpoint, &init, Duration::ZERO),
                endpoint,
                init,
                backoff: Box::new(backoff::initial_connect(SmallRng::from_os_rng())),
                next_version,
            },
        );
    }

    /// Drop every connection and every pending reconnect — the first act of a
    /// recovery pass (§11), which then re-dials under a fresh term. Assignment
    /// versions restart from zero for a worker that is dialed again, which is
    /// safe because a new session resets the worker's fence (P1.1 rule 2).
    pub fn clear(&mut self) {
        self.workers.clear();
    }

    /// Drop a worker's connection outright — TTL expiry, a same-host restart, or
    /// a graceful `Shutdown`. No reconnect follows.
    pub fn remove(&mut self, worker_id: WorkerId) {
        if self.workers.remove(&worker_id).is_some() {
            tracing::info!(worker_id = worker_id.get(), "control stream dropped");
        }
    }

    /// Push one scope's **full desired set** to a connected worker, bumping its
    /// assignment version.
    ///
    /// The single send path: first connect, reconnect, and tick all reach the
    /// wire through here, so there is no second copy of the `AssignTasks`
    /// construction to drift. Returns the version that went out, or `None` when
    /// the worker is not connected.
    ///
    /// The loop decides *whether* to call this via `stair_scheduler::diff`
    /// (unchanged `(worker, scope)` pairs are omitted; an included empty set
    /// is the stop signal). The worker's fingerprint no-op guard is a second
    /// line if the same set is re-pushed (reconnect, unacked retry).
    ///
    /// A closed sender is not an error the caller handles: it means the stream
    /// died between events, so this schedules the reconnect itself.
    pub fn push_scope(
        &mut self,
        worker_id: WorkerId,
        scope: ScopeId,
        plan: ScopePlan,
    ) -> Option<AssignmentVersion> {
        let conn = self.workers.get_mut(&worker_id)?;
        let ConnState::Connected { sender, .. } = &conn.state else {
            return None;
        };

        let sender = sender.clone();
        let version = AssignmentVersion::new(conn.next_version.get() + 1);
        conn.next_version = version;

        let sent = sender.send(pb::worker::WorkerControlRequest {
            request: Some(pb::worker::worker_control_request::Request::AssignTasks(
                pb::worker::AssignTasks {
                    assignment_version: version.get(),
                    scope_id: scope.get(),
                    specs: plan.specs,
                    task_ids_to_ack: packed(plan.task_ids_to_ack),
                    // Always `Some`, never a bare empty list: "run nothing" and
                    // "no opinion" are different statements on this wire.
                    desired_set: Some(pb::worker::TaskIdSet {
                        task_ids: packed(plan.desired_set),
                    }),
                },
            )),
        });

        if sent.is_err() {
            self.schedule_reconnect(worker_id);
            return None;
        }
        Some(version)
    }

    /// The next connection fact from any worker.
    ///
    /// Cancel-safe: every byte of state lives in `self`, and the returned future
    /// borrows rather than owns it, so dropping it mid-poll (as `select!` does
    /// on every iteration) loses nothing.
    pub async fn next_event(&mut self) -> StreamEvent {
        std::future::poll_fn(|cx| self.poll_next_event(cx)).await
    }

    fn poll_next_event(&mut self, cx: &mut Context<'_>) -> Poll<StreamEvent> {
        // Reconnects first (`rpc.rs:441,451-453`): a worker must never flip to
        // `Connected` halfway through the response scan.
        if let Some(event) = self.poll_reconnects(cx) {
            return Poll::Ready(event);
        }
        if let Some(event) = self.poll_responses(cx) {
            return Poll::Ready(event);
        }
        Poll::Pending
    }

    fn poll_reconnects(&mut self, cx: &mut Context<'_>) -> Option<StreamEvent> {
        for _ in 0..MAX_RETRIES_PER_POLL {
            let (worker_id, result) = self.poll_one_dial(cx)?;
            let err = match result {
                Ok(session) => {
                    self.open_session(worker_id, session);
                    return Some(StreamEvent::Connected(worker_id));
                }
                Err(err) => err,
            };

            tracing::warn!(
                worker_id = worker_id.get(),
                error = &err as &dyn std::error::Error,
                "control stream dial failed",
            );
            // Retrying leaves nothing to report: loop round so the freshly
            // installed future is polled and registers its waker.
            if !self.retry(worker_id) {
                return Some(StreamEvent::Unreachable(worker_id));
            }
        }

        cx.waker().wake_by_ref();
        None
    }

    /// The first dial to finish this poll. The borrow of `workers` ends with the
    /// returned value, which is what lets the caller install the next attempt.
    fn poll_one_dial(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Option<(WorkerId, Result<Session, ConnectError>)> {
        for (&worker_id, conn) in &mut self.workers {
            let ConnState::Reconnecting(connecting) = &mut conn.state else {
                continue;
            };
            if let Poll::Ready(result) = connecting.as_mut().poll(cx) {
                return Some((worker_id, result));
            }
        }
        None
    }

    fn poll_responses(&mut self, cx: &mut Context<'_>) -> Option<StreamEvent> {
        let mut broken = None;
        for (&worker_id, conn) in &mut self.workers {
            let ConnState::Connected { responses, .. } = &mut conn.state else {
                continue;
            };

            // `next_response` is a thin wrapper over `tonic::Streaming`'s own
            // `poll_next`: all decoder state lives in the stream, so building
            // the future fresh on each poll is equivalent to polling the stream
            // directly — and avoids storing a future that borrows `self`.
            let mut next = std::pin::pin!(responses.next_response());
            match next.as_mut().poll(cx) {
                Poll::Pending => {}
                Poll::Ready(Ok(response)) => {
                    return Some(StreamEvent::Response(worker_id, response));
                }
                Poll::Ready(Err(err)) => {
                    tracing::warn!(
                        worker_id = worker_id.get(),
                        error = &err as &dyn std::error::Error,
                        "control stream lost",
                    );
                    broken = Some(worker_id);
                    break;
                }
            }
        }

        let worker_id = broken?;
        self.schedule_reconnect(worker_id);
        Some(StreamEvent::Reconnecting(worker_id))
    }

    fn open_session(&mut self, worker_id: WorkerId, (sender, responses, _ack): Session) {
        let Some(conn) = self.workers.get_mut(&worker_id) else {
            return;
        };
        tracing::info!(worker_id = worker_id.get(), "control stream established");
        conn.state = ConnState::Connected {
            sender,
            responses: Box::new(responses),
        };
    }

    /// Move an established connection back to `Reconnecting` under the patient,
    /// unbounded policy (P1.1 rule 7): the worker may be down for a while.
    fn schedule_reconnect(&mut self, worker_id: WorkerId) {
        if let Some(conn) = self.workers.get_mut(&worker_id) {
            conn.backoff = Box::new(backoff::reconnect(SmallRng::from_os_rng()));
        }
        // The reconnect policy is unbounded, so this never drops the connection
        // — it only takes that policy's first (jittered) delay.
        self.retry(worker_id);
    }

    /// Schedule the next attempt for a failed dial. `false` once the connection's
    /// try budget is spent — the connection is dropped.
    fn retry(&mut self, worker_id: WorkerId) -> bool {
        let Some(conn) = self.workers.get_mut(&worker_id) else {
            return false;
        };
        let Some(delay) = conn.backoff.next() else {
            tracing::warn!(
                worker_id = worker_id.get(),
                "giving up on the worker's control stream",
            );
            self.workers.remove(&worker_id);
            return false;
        };

        conn.state = connecting(&conn.endpoint, &conn.init, delay);
        true
    }
}

/// The endpoint settings are the P1.1 contract, not tuning (§4 "Endpoint
/// settings"), so every worker is dialed the same way.
fn endpoint_for(row: &WorkerRow) -> ConfiguredEndpoint {
    ConfiguredEndpoint {
        uri: row.host.http_uri(),
        tcp_nodelay: TCP_NODELAY,
        connect_timeout: CONNECT_TIMEOUT,
        max_decoding_message_size: MAX_DECODING_MESSAGE_SIZE,
        initial_connection_window_size: INITIAL_CONNECTION_WINDOW_SIZE,
    }
}

/// The backoff sleep lives **inside** the stored future rather than beside it,
/// so `ConnState::Reconnecting` is the whole story of a pending dial — one
/// state, one poll site, no timer bookkeeping on the connection. That is also
/// why this is not `stair_control::reconnect_future`, which boxes the
/// handshake alone.
fn connecting(
    endpoint: &ConfiguredEndpoint,
    init: &pb::worker::Init,
    delay: Duration,
) -> ConnState {
    let endpoint = endpoint.clone();
    let init = init.clone();

    ConnState::Reconnecting(Box::pin(async move {
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        open_control_stream(endpoint, init).await
    }))
}

/// Task ids as the wire carries them: opaque `uint64`, packed
/// `{spec_id, instance_idx}` (`stair_control::TaskId`).
fn packed(ids: Vec<TaskId>) -> Vec<u64> {
    ids.into_iter().map(TaskId::get).collect()
}

/// The worst failure in a scope, by RisingWave's `score` (`rpc.rs:1475-1530`
/// reduced to one line). Retry policy per task is later work; ranking is not.
pub fn root_cause(failures: &[pb::worker::ScopeFailure]) -> Option<&pb::worker::ScopeFailure> {
    failures.iter().max_by_key(|failure| failure.score)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry::{HostAddress, test_row};

    fn row() -> WorkerRow {
        test_row(1, HostAddress::new("worker-0", 6700))
    }

    fn failure(score: i32) -> pb::worker::ScopeFailure {
        pb::worker::ScopeFailure {
            scope_id: 0,
            task_id: None,
            error: format!("score {score}"),
            score,
            object_name: String::new(),
            sqlstate: String::new(),
            redacted_message: String::new(),
            retry_hint: 0,
        }
    }

    #[test]
    fn every_worker_is_dialed_with_the_same_endpoint_contract() {
        let endpoint = endpoint_for(&row());

        assert_eq!(endpoint.uri, "http://worker-0:6700");
        assert!(endpoint.tcp_nodelay);
        assert!(endpoint.max_decoding_message_size > 4 * 1024 * 1024);
    }

    #[tokio::test]
    async fn dialing_stamps_the_term_and_keeps_the_version_counter() {
        let mut manager = ControlStreamManager::new();
        let row = row();

        manager.dial(&row, &TermId::new("term-a"), 3, 1);
        manager
            .workers
            .get_mut(&row.worker_id)
            .expect("dialed")
            .next_version = AssignmentVersion::new(7);
        manager.dial(&row, &TermId::new("term-b"), 4, 2);

        let conn = manager.workers.get(&row.worker_id).expect("redialed");
        assert_eq!(conn.init.term_id, "term-b");
        assert_eq!(conn.init.config_epoch, 2);
        assert_eq!(conn.init.term_seq, 4);
        assert_eq!(
            conn.next_version,
            AssignmentVersion::new(7),
            "assignment versions must never rewind for a worker id",
        );
    }

    #[tokio::test]
    async fn a_disconnected_worker_cannot_be_pushed_to() {
        let mut manager = ControlStreamManager::new();
        manager.dial(&row(), &TermId::new("term-a"), 0, 1);

        assert!(
            manager
                .push_scope(WorkerId::new(1), ScopeId::new(0), ScopePlan::default())
                .is_none()
        );
        assert!(
            manager
                .push_scope(WorkerId::new(404), ScopeId::new(0), ScopePlan::default())
                .is_none()
        );
    }

    #[tokio::test]
    async fn an_unreachable_worker_is_dropped_once_its_budget_is_spent() {
        // Port 1 on loopback refuses immediately, so the five initial-connect
        // tries burn down in milliseconds of jittered backoff.
        let mut manager = ControlStreamManager::new();
        let mut row = row();
        row.host = HostAddress::new("127.0.0.1", 1);
        manager.dial(&row, &TermId::new("term-a"), 0, 1);

        let event = tokio::time::timeout(Duration::from_secs(30), manager.next_event())
            .await
            .expect("the bounded initial-connect policy must terminate");

        assert!(matches!(event, StreamEvent::Unreachable(id) if id == row.worker_id));
        assert!(manager.workers.is_empty());
    }

    #[test]
    fn root_cause_picks_the_highest_score() {
        assert_eq!(root_cause(&[]), None);
        assert_eq!(
            root_cause(&[failure(1), failure(9), failure(4)]),
            Some(&failure(9))
        );
    }
}
