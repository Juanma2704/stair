// SPDX-License-Identifier: Apache-2.0
use std::any::Any;
use std::borrow::Cow;
use std::fmt;
use std::future::Future;
use std::time::Duration;

use tokio::task::{AbortHandle, JoinError, JoinHandle};
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

use crate::catch_unwind_async;

/// Opaque panic from a Completes job body.
///
/// [`Display`](fmt::Display) is the panic payload (`&str` / `String`, or a
/// placeholder for other types). This type does not log.
#[derive(Debug)]
pub struct JobPanic {
    message: String,
}

impl JobPanic {
    fn from_payload(payload: Box<dyn Any + Send>) -> Self {
        Self {
            message: panic_message(payload),
        }
    }
}

impl fmt::Display for JobPanic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for JobPanic {}

/// Error from [`TemporaryJob::join`] / shutdown: panic or abort only.
///
/// A job's own `Result` stays nested in `T`. Outer [`JobError`] is not
/// business logic.
#[derive(Debug)]
pub enum JobError {
    /// The job body panicked; [`TemporaryJob::spawn`] turned it into this
    /// error so the task future itself completed.
    Panicked(JobPanic),
    /// The task was aborted (grace expiry on
    /// [`TemporaryJob::shutdown_within`], or [`TemporaryJob::abort_handle`]).
    Aborted,
}

impl fmt::Display for JobError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Panicked(panic) => write!(f, "job panicked: {panic}"),
            Self::Aborted => f.write_str("job aborted"),
        }
    }
}

impl std::error::Error for JobError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Panicked(panic) => Some(panic),
            Self::Aborted => None,
        }
    }
}

/// Completes-job handle: spawn, run a unit of work, take `T` on join.
///
/// [`spawn`](Self::spawn) takes a child token of `parent`, wraps the body in
/// [`catch_unwind_async`](crate::catch_unwind_async), and is `#[must_use]`.
/// The [`JoinHandle`] after that wrap is the result socket — not a oneshot,
/// not an mpsc. Dropping this value detaches the task.
///
/// [`join`](Self::join) waits without cancelling. Cancel is
/// [`shutdown`](Self::shutdown) / [`shutdown_within`](Self::shutdown_within).
/// Do not put `join(self)` in a `select!` loop arm: dropping the losing
/// branch detaches. Event loops park `join()` in a `FuturesUnordered` and
/// `select!` on `joins.next()`.
#[derive(Debug)]
#[must_use = "a TemporaryJob that is never joined detaches the task it owns"]
pub struct TemporaryJob<T> {
    name: Cow<'static, str>,
    handle: JoinHandle<Result<T, JobPanic>>,
    shutdown: CancellationToken,
}

impl<T: Send + 'static> TemporaryJob<T> {
    /// Spawn a Completes job: child token of `parent`, catch-unwind included.
    ///
    /// # Panics
    ///
    /// Panics if called outside a Tokio runtime.
    pub fn spawn<N, F, Fut>(name: N, parent: &CancellationToken, f: F) -> Self
    where
        N: Into<Cow<'static, str>>,
        F: FnOnce(CancellationToken) -> Fut,
        Fut: Future<Output = T> + Send + 'static,
    {
        let shutdown = parent.child_token();
        let fut = f(shutdown.clone());
        let handle = tokio::spawn(async move {
            catch_unwind_async(fut)
                .await
                .map_err(JobPanic::from_payload)
        });

        Self {
            name: name.into(),
            handle,
            shutdown,
        }
    }
}

impl<T> TemporaryJob<T> {
    /// The job's name, for diagnostics.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Abort handle for a join already parked elsewhere.
    ///
    /// Aborting does not detach: the owner must still await via
    /// [`join`](Self::join), [`shutdown`](Self::shutdown), or
    /// [`shutdown_within`](Self::shutdown_within).
    pub fn abort_handle(&self) -> AbortHandle {
        self.handle.abort_handle()
    }

    /// Wait until the task exits. Does **not** cancel.
    pub async fn join(self) -> Result<T, JobError> {
        job_result(self.handle.await)
    }

    /// Cancel the job, then wait for it to finish.
    ///
    /// # Errors
    ///
    /// [`JobError::Panicked`] if the body panicked; [`JobError::Aborted`] if
    /// the task was aborted.
    pub async fn shutdown(self) -> Result<T, JobError> {
        tracing::info!(task = %self.name, "stopping task");
        self.shutdown.cancel();
        let outcome = job_result(self.handle.await);
        tracing::info!(task = %self.name, "task stopped");
        outcome
    }

    /// Cancel, join under `grace`, and **abort** (then await) if the deadline
    /// expires — never detach.
    pub async fn shutdown_within(self, grace: Duration) -> Result<T, JobError> {
        tracing::info!(task = %self.name, "stopping task");
        self.shutdown.cancel();
        let mut handle = self.handle;
        let joined = match timeout(grace, &mut handle).await {
            Ok(join) => join,
            Err(_) => {
                handle.abort();
                handle.await
            }
        };
        let outcome = job_result(joined);
        tracing::info!(task = %self.name, "task stopped");
        outcome
    }
}

fn job_result<T>(joined: Result<Result<T, JobPanic>, JoinError>) -> Result<T, JobError> {
    match joined {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(panic)) => Err(JobError::Panicked(panic)),
        Err(_) => Err(JobError::Aborted),
    }
}

fn panic_message(payload: Box<dyn Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<String>() {
        return s.clone();
    }
    if let Some(s) = payload.downcast_ref::<&'static str>() {
        return (*s).to_string();
    }
    "Box<dyn Any>".to_string()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use futures::stream::{FuturesUnordered, StreamExt};
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::ServiceTask;

    async fn never_i32(msg: &'static str) -> i32 {
        panic!("{msg}");
    }

    #[tokio::test]
    async fn join_returns_ok_without_cancel() {
        let root = CancellationToken::new();
        let job = TemporaryJob::spawn("t1", &root, |_cancel| async { 42 });

        assert_eq!(job.join().await.expect("T"), 42);
        assert!(!root.is_cancelled());
    }

    #[tokio::test]
    async fn join_of_panicking_body_is_job_panic() {
        let root = CancellationToken::new();
        let job = TemporaryJob::spawn("t2", &root, |_cancel| async {
            panic!("actor boom");
        });

        match job.join().await {
            Err(JobError::Panicked(panic)) => {
                assert!(
                    panic.to_string().contains("actor boom"),
                    "Display from payload, got {panic}"
                );
            }
            other => panic!("expected JobError::Panicked, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn parent_cancel_completes_job_and_join_returns_value() {
        let root = CancellationToken::new();
        let job = TemporaryJob::spawn("t3", &root, |cancel| async move {
            cancel.cancelled().await;
            7
        });

        root.cancel();
        assert_eq!(job.join().await.expect("T"), 7);
    }

    #[tokio::test]
    async fn parked_joins_yield_in_any_order_and_drop_next_does_not_detach() {
        let root = CancellationToken::new();
        let a = TemporaryJob::spawn("a", &root, |_c| async { 1 });
        let b = TemporaryJob::spawn("b", &root, |_c| async { 2 });
        let c = TemporaryJob::spawn("c", &root, |_c| never_i32("third"));

        let mut joins = FuturesUnordered::new();
        joins.push(a.join());
        joins.push(b.join());
        joins.push(c.join());

        tokio::select! {
            biased;
            () = std::future::ready(()) => {}
            _ = joins.next() => unreachable!("ready wins; dropping next must not detach"),
        }

        let mut oks = Vec::new();
        let mut panics = 0usize;
        while let Some(result) = joins.next().await {
            match result {
                Ok(v) => oks.push(v),
                Err(JobError::Panicked(_)) => panics += 1,
                Err(JobError::Aborted) => panic!("unexpected abort"),
            }
        }
        oks.sort_unstable();
        assert_eq!(oks, [1, 2]);
        assert_eq!(panics, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_within_aborts_on_expiry_and_frees_the_slot() {
        let root = CancellationToken::new();
        let dropped = Arc::new(AtomicBool::new(false));
        let job = {
            let dropped = Arc::clone(&dropped);
            TemporaryJob::spawn(format!("job/{}", 1), &root, |_token| async move {
                struct Flag(Arc<AtomicBool>);
                impl Drop for Flag {
                    fn drop(&mut self) {
                        self.0.store(true, Ordering::SeqCst);
                    }
                }
                let _flag = Flag(dropped);
                std::future::pending::<()>().await;
            })
        };

        let outcome = job.shutdown_within(Duration::from_millis(50)).await;

        assert!(
            matches!(outcome, Err(JobError::Aborted)),
            "ignore-cancel + shutdown_within is Aborted, got {outcome:?}"
        );
        assert!(
            dropped.load(Ordering::SeqCst),
            "abort-on-expiry must drop the task future; detaching would leak the slot"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn shutting_down_temporary_job_does_not_cancel_a_sibling_child() {
        let root = CancellationToken::new();
        let sibling_cancelled = Arc::new(AtomicBool::new(false));

        let job = TemporaryJob::spawn("job", &root, |token| async move {
            token.cancelled().await;
        });

        let sibling = {
            let sibling_cancelled = Arc::clone(&sibling_cancelled);
            ServiceTask::spawn_child("admin", &root, |token| async move {
                tokio::select! {
                    () = token.cancelled() => {
                        sibling_cancelled.store(true, Ordering::SeqCst);
                    }
                    () = tokio::time::sleep(Duration::from_millis(200)) => {}
                }
            })
        };

        assert!(job.shutdown().await.is_ok());
        tokio::time::sleep(Duration::from_millis(50)).await;

        assert!(
            !sibling_cancelled.load(Ordering::SeqCst),
            "Completes job end must not cancel a load-bearing sibling"
        );
        assert!(sibling.shutdown().await.is_ok());
    }

    #[tokio::test]
    async fn name_is_preserved() {
        let root = CancellationToken::new();
        let job = TemporaryJob::spawn(format!("apply/{}", 3), &root, |_c| async {});
        assert_eq!(job.name(), "apply/3");
        assert!(job.join().await.is_ok());
    }
}
