// SPDX-License-Identifier: Apache-2.0
//! Job/actor panic boundary: catch an unwind so a single job failure does not
//! abort the worker process.
//!
//! RisingWave aborts on panic by default
//! (`inspiration/risingwave/src/utils/runtime/src/panic_hook.rs:32-34`) but
//! skips abort inside an `rw_catch_unwind` scope that sets a task-local flag
//! the hook reads (`inspiration/risingwave/src/common/src/util/panic.rs`).
//! This module is that escape hatch, reimplemented minimally on stable Rust
//! for Stair's multi-job workers: wrap each job/actor body, not the whole
//! process.

use std::any::Any;
use std::future::Future;
use std::panic::{AssertUnwindSafe, UnwindSafe};
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::task::futures::TaskLocalFuture;
use tokio::task_local;

task_local! {
    /// Presence means the current task is inside [`catch_unwind_async`] (or
    /// [`catch_unwind`]). Read by [`crate::set_panic_hook`].
    static CATCH_UNWIND: ();
}

/// Returns whether the current task is inside a [`catch_unwind_async`] /
/// [`catch_unwind`] scope.
///
/// Used by the process panic hook to skip abort when a job boundary is
/// deliberately catching the unwind.
#[must_use]
pub fn is_catching_unwind() -> bool {
    CATCH_UNWIND.try_with(|_| ()).is_ok()
}

/// Invokes a closure, capturing an unwinding panic if one occurs, under the
/// task-local flag that suppresses abort-on-panic.
///
/// Prefer [`catch_unwind_async`] for async job bodies.
pub fn catch_unwind<F, R>(f: F) -> std::thread::Result<R>
where
    F: FnOnce() -> R + UnwindSafe,
{
    CATCH_UNWIND.sync_scope((), || std::panic::catch_unwind(f))
}

/// Runs `fut` to completion, capturing an unwinding panic as
/// `Err(payload)` instead of letting it escape the task.
///
/// # When to use
///
/// Wrap **each Runs job/actor task body** on a multi-job worker (per-phase
/// classification). Completes jobs get this wrap from
/// [`crate::TemporaryJob::spawn`] — do not re-wrap to mean "this is a
/// Completes job". Do **not** wrap the entire process (`run_process`
/// callback) — uncaught panics outside this boundary still abort via
/// [`crate::set_panic_hook`].
///
/// The future is wrapped in [`AssertUnwindSafe`]: job bodies routinely capture
/// state that is not formally `UnwindSafe`. Callers that need strict
/// unwind-safety should pass an already-`UnwindSafe` future and treat a
/// caught panic as leaving that state inconsistent.
///
/// # Interaction with [`crate::set_panic_hook`]
///
/// While this future is polled, [`is_catching_unwind`] is true, so the
/// abort-on-panic hook does **not** abort. A panic becomes the `Err` arm
/// here; the enclosing [`crate::ServiceTask`] can then complete normally and
/// the caller treats the outcome as a job failure.
///
/// A panic in a `ServiceTask` **without** this boundary still surfaces as
/// [`tokio::task::JoinError::is_panic`] on [`crate::ServiceTask::shutdown`] —
/// and with the process hook installed, that path aborts before join returns.
pub fn catch_unwind_async<F>(fut: F) -> TaskLocalFuture<(), CatchUnwind<F>>
where
    F: Future,
{
    CATCH_UNWIND.scope((), CatchUnwind::new(fut))
}

/// Future that polls an inner future under [`std::panic::catch_unwind`] per
/// poll, returning `Err` if a panic occurs.
///
/// Produced by [`catch_unwind_async`]; not typically constructed by hand.
#[derive(Debug)]
#[must_use = "futures do nothing unless polled"]
pub struct CatchUnwind<F> {
    fut: AssertUnwindSafe<F>,
}

impl<F> CatchUnwind<F> {
    fn new(fut: F) -> Self {
        Self {
            fut: AssertUnwindSafe(fut),
        }
    }
}

impl<F: Future> Future for CatchUnwind<F> {
    type Output = Result<F::Output, Box<dyn Any + Send>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `AssertUnwindSafe<F>` is `repr(transparent)` over `F`; we
        // only project the inner future and never move it after pinning.
        let fut = unsafe { self.map_unchecked_mut(|s| &mut s.fut.0) };
        match std::panic::catch_unwind(AssertUnwindSafe(|| fut.poll(cx))) {
            Ok(Poll::Pending) => Poll::Pending,
            Ok(Poll::Ready(value)) => Poll::Ready(Ok(value)),
            Err(payload) => Poll::Ready(Err(payload)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn is_catching_unwind_false_outside_scope() {
        assert!(!is_catching_unwind());
    }

    #[test]
    fn catch_unwind_sync_captures_panic() {
        let result = catch_unwind(|| panic!("sync job"));
        assert!(result.is_err());
        assert!(!is_catching_unwind());
    }

    #[test]
    fn catch_unwind_sync_sets_flag_during_call() {
        catch_unwind(|| {
            assert!(is_catching_unwind());
        })
        .expect("no panic");
    }

    #[tokio::test]
    async fn catch_unwind_async_returns_ok() {
        let result = catch_unwind_async(async { 42 }).await;
        assert_eq!(result.expect("no panic"), 42);
    }

    #[tokio::test]
    async fn catch_unwind_async_captures_panic() {
        let result = catch_unwind_async(async {
            panic!("job boom");
        })
        .await;
        assert!(result.is_err());
        assert!(!is_catching_unwind());
    }

    #[tokio::test]
    async fn catch_unwind_async_sets_flag_while_polling() {
        catch_unwind_async(async {
            assert!(is_catching_unwind());
        })
        .await
        .expect("no panic");
    }
}
