// SPDX-License-Identifier: Apache-2.0
use std::borrow::Cow;
use std::future::Future;
use std::time::Duration;

use tokio::task::{AbortHandle, JoinError, JoinHandle};
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

/// How a [`ServiceTask::shutdown_within`] join finished.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopOutcome {
    /// The task returned after cancel (or finished on its own before abort).
    Joined,
    /// The grace period expired and the task was [`JoinHandle::abort`]ed.
    Aborted,
    /// The task panicked; join surfaced [`JoinError::is_panic`].
    Panicked,
}

/// A named, cancellable task the owner is expected to join before the process
/// exits.
///
/// This is the join primitive [`run_process`](crate::run_process) deliberately
/// does not provide, modelled on RisingWave's `Service`
/// (`inspiration/risingwave/src/cmd_all/src/standalone.rs:183-231`): a name for
/// diagnostics, a `JoinHandle`, and the token that stops it. RisingWave gives
/// each service its own runtime; Stair v1 runs one runtime per process, so the
/// runtime field is dropped (`phase-0/risingwave/cmd-entry.md` §3, "do not
/// copy"). Spawn grain is caller law. Extra runtimes need a new spec — not a
/// casual add from this crate.
///
/// Spawn kind follows Arroyo's `child` vs `clone_temporary` rule
/// (`impl/phases/phase-0/indexing/arroyo/worker-supervision.md` §3): choose
/// [`spawn_child`](Self::spawn_child) for load-bearing control-plane work and
/// [`spawn_temporary`](Self::spawn_temporary) for disposable **Runs** slots
/// (`Output = ()`). Completes jobs (run a unit of work and return `T`) use
/// [`crate::TemporaryJob::spawn`], not this type.
///
/// Both use a child token of `parent`, so process shutdown still cancels them;
/// the kind encodes whether an unexpected end is fatal to the binary (caller
/// policy) or routine.
///
/// A named handle per spawned unit — no `JoinSet` — is the Phase-0 decision
/// (`core-service-tokio-shape.md` §B): the task set is small and heterogeneous,
/// and each unit is awaited individually in reverse start order.
#[derive(Debug)]
#[must_use = "a ServiceTask that is never shut down leaks the task it owns"]
pub struct ServiceTask {
    name: Cow<'static, str>,
    handle: JoinHandle<()>,
    shutdown: CancellationToken,
}

impl ServiceTask {
    /// Spawn a **load-bearing** task: child token of `parent`.
    ///
    /// Use for control-plane work that the binary should treat as fatal if it
    /// dies unexpectedly (admin session owner, gRPC accept loop later, etc.).
    /// This crate only makes the token relationship clear — exiting the process
    /// on unexpected end is the caller's policy.
    ///
    /// Cancelling `parent` (the root token from
    /// [`run_process`](crate::run_process)) cancels this task;
    /// [`shutdown`](Self::shutdown) cancels only this task.
    ///
    /// Arroyo precedent: `ShutdownGuard::child`
    /// (`impl/phases/phase-0/indexing/arroyo/worker-supervision.md` §3).
    ///
    /// # Panics
    ///
    /// Panics if called outside a Tokio runtime.
    pub fn spawn_child<N, F, Fut>(name: N, parent: &CancellationToken, f: F) -> Self
    where
        N: Into<Cow<'static, str>>,
        F: FnOnce(CancellationToken) -> Fut,
        Fut: Future<Output = ()> + Send + 'static,
    {
        Self::spawn_with_token(name.into(), parent.child_token(), f)
    }

    /// Spawn a **disposable Runs** task: child token of `parent`, end is routine.
    ///
    /// Use for job/actor slots on a multi-job worker (`Output = ()`). Completes
    /// jobs that return `T` use [`crate::TemporaryJob::spawn`] (catch-unwind
    /// included). Parent cancel still stops the task on process shutdown;
    /// ending early is expected (caller restarts or reports failure without
    /// exiting the process). This launch does **not** catch panics.
    ///
    /// Arroyo precedent: `ShutdownGuard::clone_temporary` /
    /// `spawn_temporary`
    /// (`impl/phases/phase-0/indexing/arroyo/worker-supervision.md` §3).
    ///
    /// # Panics
    ///
    /// Panics if called outside a Tokio runtime.
    pub fn spawn_temporary<N, F, Fut>(name: N, parent: &CancellationToken, f: F) -> Self
    where
        N: Into<Cow<'static, str>>,
        F: FnOnce(CancellationToken) -> Fut,
        Fut: Future<Output = ()> + Send + 'static,
    {
        // Same child-token wiring as spawn_child: process shutdown must still
        // cancel job slots. The API name is the supervision policy; Drop does
        // not cancel the process token (unlike Arroyo's load-bearing guards).
        Self::spawn_with_token(name.into(), parent.child_token(), f)
    }

    /// Alias for [`spawn_child`](Self::spawn_child) — load-bearing default.
    ///
    /// Prefer naming `spawn_child` / `spawn_temporary` at call sites so the
    /// supervision intent stays visible.
    ///
    /// # Panics
    ///
    /// Panics if called outside a Tokio runtime.
    pub fn spawn<N, F, Fut>(name: N, parent: &CancellationToken, f: F) -> Self
    where
        N: Into<Cow<'static, str>>,
        F: FnOnce(CancellationToken) -> Fut,
        Fut: Future<Output = ()> + Send + 'static,
    {
        Self::spawn_child(name, parent, f)
    }

    fn spawn_with_token<F, Fut>(name: Cow<'static, str>, shutdown: CancellationToken, f: F) -> Self
    where
        F: FnOnce(CancellationToken) -> Fut,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let handle = tokio::spawn(f(shutdown.clone()));

        Self {
            name,
            handle,
            shutdown,
        }
    }

    /// The task's name, for diagnostics.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Abort handle for a join already parked elsewhere (worker-host reset).
    ///
    /// Aborting does not detach: the owner must still await the original
    /// [`JoinHandle`] (via [`shutdown`](Self::shutdown) /
    /// [`shutdown_within`](Self::shutdown_within) or a parked join).
    pub fn abort_handle(&self) -> AbortHandle {
        self.handle.abort_handle()
    }

    /// Cancel the task and wait for it to finish.
    ///
    /// The two halves are not interchangeable: cancelling only *asks*, and the
    /// caller must not rebuild the resources the task holds until the await
    /// returns.
    ///
    /// # Errors
    ///
    /// Returns the [`JoinError`] if the task panicked or was aborted.
    ///
    /// With the abort-on-panic hook from [`run_process`](crate::run_process),
    /// an *uncaught* panic aborts the process before join returns. Wrap job
    /// bodies in [`crate::catch_unwind_async`] so a job panic becomes a
    /// returned error the caller handles, and the task can complete without
    /// aborting.
    pub async fn shutdown(self) -> Result<(), JoinError> {
        tracing::info!(task = %self.name, "stopping task");
        self.shutdown.cancel();
        let outcome = self.handle.await;
        tracing::info!(task = %self.name, "task stopped");
        outcome
    }

    /// Cancel, join under `grace`, and **abort** (then await) if the deadline
    /// expires — never detach.
    ///
    /// Passing the [`JoinHandle`] to [`timeout`] and dropping it on expiry
    /// leaks the task. This method keeps the handle, aborts on timeout, and
    /// awaits the abort so the slot is actually freed.
    pub async fn shutdown_within(self, grace: Duration) -> StopOutcome {
        tracing::info!(task = %self.name, "stopping task");
        self.shutdown.cancel();
        let mut handle = self.handle;
        let outcome = match timeout(grace, &mut handle).await {
            Ok(join) => classify_join(join),
            Err(_) => {
                handle.abort();
                classify_join(handle.await)
            }
        };
        tracing::info!(task = %self.name, ?outcome, "task stopped");
        outcome
    }
}

fn classify_join(join: Result<(), JoinError>) -> StopOutcome {
    match join {
        Ok(()) => StopOutcome::Joined,
        Err(err) if err.is_panic() => StopOutcome::Panicked,
        Err(_) => StopOutcome::Aborted,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use super::*;
    use crate::catch_unwind_async;

    #[tokio::test(start_paused = true)]
    async fn shutdown_cancels_then_joins_the_task() {
        // Arrange
        let root = CancellationToken::new();
        let drained = Arc::new(AtomicBool::new(false));
        let task = {
            let drained = Arc::clone(&drained);
            ServiceTask::spawn_child("drainer", &root, |token| async move {
                token.cancelled().await;
                tokio::time::sleep(Duration::from_millis(50)).await;
                drained.store(true, Ordering::SeqCst);
            })
        };

        // Act
        let outcome = task.shutdown().await;

        // Assert
        assert!(outcome.is_ok());
        assert!(
            drained.load(Ordering::SeqCst),
            "shutdown must await the task's own teardown, not just cancel it"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_within_joined_still_drains() {
        let root = CancellationToken::new();
        let drained = Arc::new(AtomicBool::new(false));
        let task = {
            let drained = Arc::clone(&drained);
            ServiceTask::spawn_child("drainer", &root, |token| async move {
                token.cancelled().await;
                tokio::time::sleep(Duration::from_millis(20)).await;
                drained.store(true, Ordering::SeqCst);
            })
        };

        let outcome = task.shutdown_within(Duration::from_secs(5)).await;

        assert_eq!(outcome, StopOutcome::Joined);
        assert!(
            drained.load(Ordering::SeqCst),
            "Joined must await the task's own teardown, not just cancel it"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_within_aborts_on_expiry_and_frees_the_slot() {
        let root = CancellationToken::new();
        let dropped = Arc::new(AtomicBool::new(false));
        let task = {
            let dropped = Arc::clone(&dropped);
            ServiceTask::spawn_temporary(format!("task/{}", 1), &root, |_token| async move {
                struct Flag(Arc<AtomicBool>);
                impl Drop for Flag {
                    fn drop(&mut self) {
                        self.0.store(true, Ordering::SeqCst);
                    }
                }
                let _flag = Flag(dropped);
                // Ignore cancel: only abort frees this slot.
                std::future::pending::<()>().await;
            })
        };

        let outcome = task.shutdown_within(Duration::from_millis(50)).await;

        assert_eq!(outcome, StopOutcome::Aborted);
        assert!(
            dropped.load(Ordering::SeqCst),
            "abort-on-expiry must drop the task future; detaching would leak the slot"
        );
    }

    #[tokio::test]
    async fn spawn_accepts_owned_cow_names() {
        let root = CancellationToken::new();
        let task = ServiceTask::spawn_temporary(format!("task/{}", 7), &root, |token| async move {
            token.cancelled().await;
        });
        assert_eq!(task.name(), "task/7");
        root.cancel();
        assert!(task.shutdown().await.is_ok());
    }

    #[tokio::test]
    async fn cancelling_the_parent_cancels_a_child_task() {
        // Arrange
        let root = CancellationToken::new();
        let task = ServiceTask::spawn_child("child", &root, |token| async move {
            token.cancelled().await;
        });

        // Act
        root.cancel();

        // Assert
        assert!(task.shutdown().await.is_ok());
    }

    #[tokio::test]
    async fn cancelling_the_parent_cancels_a_temporary_task() {
        // Arrange
        let root = CancellationToken::new();
        let task = ServiceTask::spawn_temporary("job", &root, |token| async move {
            token.cancelled().await;
        });

        // Act
        root.cancel();

        // Assert
        assert!(task.shutdown().await.is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn shutting_down_temporary_does_not_cancel_a_sibling_child() {
        // Arrange
        let root = CancellationToken::new();
        let sibling_cancelled = Arc::new(AtomicBool::new(false));

        let job = ServiceTask::spawn_temporary("job", &root, |token| async move {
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

        // Act
        assert!(job.shutdown().await.is_ok());
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Assert
        assert!(
            !sibling_cancelled.load(Ordering::SeqCst),
            "disposable job end must not cancel a load-bearing sibling"
        );
        assert!(sibling.shutdown().await.is_ok());
    }

    #[tokio::test]
    async fn shutdown_reports_a_panicking_task() {
        // Arrange — no catch_unwind_async; panic escapes the task future.
        // Without the process panic hook (tests do not install it), join
        // surfaces JoinError::is_panic.
        let root = CancellationToken::new();
        let task = ServiceTask::spawn_child("panicker", &root, |_token| async move {
            panic!("plane boundary");
        });

        // Act
        let outcome = task.shutdown().await;

        // Assert
        assert!(outcome.is_err_and(|err| err.is_panic()));
    }

    #[tokio::test]
    async fn temporary_job_with_boundary_joins_ok_after_caught_panic() {
        // Arrange — panic inside catch_unwind_async is job failure, not task panic.
        let root = CancellationToken::new();
        let task = ServiceTask::spawn_temporary("job", &root, |_token| async move {
            let outcome = catch_unwind_async(async {
                panic!("actor");
            })
            .await;
            assert!(
                outcome.is_err(),
                "job boundary must turn panic into Err for the caller"
            );
        });

        // Act / Assert — task completes normally; process would not abort.
        assert!(task.shutdown().await.is_ok());
    }

    #[tokio::test]
    async fn spawn_aliases_spawn_child() {
        let root = CancellationToken::new();
        let task = ServiceTask::spawn("alias", &root, |token| async move {
            token.cancelled().await;
        });
        root.cancel();
        assert!(task.shutdown().await.is_ok());
    }
}
