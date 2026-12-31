// SPDX-License-Identifier: Apache-2.0
use std::future::Future;
use std::pin::pin;
use std::process::exit;

use tokio::signal::unix::{SignalKind, signal};
use tokio_util::sync::CancellationToken;

use crate::set_panic_hook;

const MAIN_THREAD_NAME: &str = "stair-main";
const WORKER_THREADS_ENV: &str = "STAIR_TOKIO_WORKER_THREADS";
const EXIT_GRACEFUL: i32 = 0;
const EXIT_FORCED: i32 = 1;

#[derive(Debug, PartialEq, Eq)]
struct InvalidWorkerThreads;

/// Stack of every runtime thread, and of the threads that parse and plan authored SQL. A view
/// is planned and executed by recursion, one level per node of its tree, and a stack overflow
/// aborts the process. `stair-batch` holds a query to `MAX_QUERY_TOKENS`, and this stack is
/// twice what the deepest measured shape needs at that count: change the two together.
/// Reserved address space; only touched pages take memory.
pub const QUERY_STACK_BYTES: usize = 128 * 1024 * 1024;

/// Unset → `Ok(None)` (Tokio default). Integer `n >= 1` → `Ok(Some(n))`.
/// Empty, `0`, non-integer, negative, or non-unicode → `Err`.
fn parse_tokio_worker_threads() -> Result<Option<usize>, InvalidWorkerThreads> {
    match std::env::var(WORKER_THREADS_ENV) {
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => Err(InvalidWorkerThreads),
        Ok(raw) => {
            let n: usize = raw.parse().map_err(|_| InvalidWorkerThreads)?;
            if n >= 1 {
                Ok(Some(n))
            } else {
                Err(InvalidWorkerThreads)
            }
        }
    }
}

/// Boot the process: install the panic hook (abort unless
/// [`crate::is_catching_unwind`]), build the one multi-thread Tokio runtime,
/// run `f` under a root [`CancellationToken`], and exit.
///
/// Reimplements RisingWave's `main_okk`
/// (`inspiration/risingwave/src/utils/runtime/src/lib.rs:69-184`) on stable
/// Rust, minus the env-var/deadlock/profiler plumbing:
///
/// - SIGINT: cancel the token, then wait for `f` while a **second** SIGINT
///   races it in a nested `select!` and force-exits (`lib.rs:140-156`).
/// - SIGTERM: cancel the token and wait for `f` unconditionally — Kubernetes
///   sends SIGKILL after its own grace period (`lib.rs:160-164`).
/// - `f` returning on its own: exit gracefully.
///
/// # Worker threads
///
/// The operator decides the worker count via `STAIR_TOKIO_WORKER_THREADS`.
/// Unset leaves Tokio's default (available parallelism / all cores). An
/// integer `n >= 1` calls [`tokio::runtime::Builder::worker_threads`]. Empty,
/// `0`, non-integer, or negative values panic at boot — the same class as a
/// runtime that cannot be built. No `RW_` / `TOKIO_` alias and no minimum
/// floor. Thread name stays `stair-main`.
///
/// The SIGINT/SIGTERM `select! { biased; }` loop is signal handling, not a
/// fairness rewrite of in-task concurrency. Yield, batch, fan-out, and spawn
/// grain stay caller law; see the crate README's shell / caller / out of
/// scope table.
///
/// # Joining background work is `f`'s responsibility
///
/// Exactly RisingWave's contract (`lib.rs:53-56`). When `f` returns, this
/// function exits **without** waiting for anything still spawned on the
/// runtime. The ordered join lives one layer up: hold each spawned unit as a
/// [`ServiceTask`](crate::ServiceTask) and `shutdown().await` it — in reverse
/// start order — before returning from `f`
/// (`inspiration/risingwave/src/cmd_all/src/standalone.rs:223-231`).
///
/// # Panics
///
/// Panics if `STAIR_TOKIO_WORKER_THREADS` is invalid, or if the Tokio
/// runtime or the SIGINT/SIGTERM handlers cannot be installed — all are
/// process-boot invariants, not recoverable conditions.
///
/// Unix only: signal handling uses `tokio::signal::unix`.
pub fn run_process<F, Fut>(f: F) -> !
where
    F: FnOnce(CancellationToken) -> Fut,
    Fut: Future<Output = ()> + Send + 'static,
{
    set_panic_hook();

    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder
        .thread_name(MAIN_THREAD_NAME)
        .thread_stack_size(QUERY_STACK_BYTES)
        .enable_all();
    if let Some(n) = parse_tokio_worker_threads()
        .expect("BUG: STAIR_TOKIO_WORKER_THREADS must be a positive integer or unset")
    {
        builder.worker_threads(n);
    }
    let runtime = builder
        .build()
        .expect("BUG: the Stair Tokio runtime must be buildable at boot");

    runtime.block_on(run_until_signalled(f));

    // Background tasks are `f`'s problem; see the doc above.
    runtime.shutdown_background();
    exit(EXIT_GRACEFUL);
}

/// Signal loop: biased select over SIGINT, SIGTERM, and `f`. Not a fairness
/// rewrite of in-task concurrency.
async fn run_until_signalled<F, Fut>(f: F)
where
    F: FnOnce(CancellationToken) -> Fut,
    Fut: Future<Output = ()> + Send + 'static,
{
    let shutdown = CancellationToken::new();
    let mut fut = pin!(f(shutdown.clone()));

    let mut sigint =
        signal(SignalKind::interrupt()).expect("BUG: SIGINT handler must be installable");
    let mut sigterm =
        signal(SignalKind::terminate()).expect("BUG: SIGTERM handler must be installable");

    tokio::select! {
        biased;

        _ = sigint.recv() => {
            tracing::info!("received ctrl-c, shutting down (press ctrl-c again to force)");
            shutdown.cancel();

            tokio::select! {
                biased;

                _ = sigint.recv() => {
                    tracing::warn!("forced shutdown");
                    // Exit here rather than unwinding: a forced shutdown must not
                    // run destructors (RisingWave `lib.rs:150-152`).
                    exit(EXIT_FORCED);
                }
                () = &mut fut => {}
            }
        }

        _ = sigterm.recv() => {
            tracing::info!("received SIGTERM, shutting down");
            shutdown.cancel();
            fut.await;
        }

        () = &mut fut => {}
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Mutex, MutexGuard, OnceLock};

    use super::*;

    fn env_lock() -> MutexGuard<'static, ()> {
        static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| Mutex::new(()))
            .lock()
            .unwrap_or_else(|err| err.into_inner())
    }

    struct EnvRestore {
        previous: Option<String>,
    }

    impl EnvRestore {
        fn set(value: &str) -> Self {
            let previous = std::env::var(WORKER_THREADS_ENV).ok();
            // SAFETY: callers hold `env_lock` for the whole test so no other
            // thread observes this key mid-update.
            unsafe {
                std::env::set_var(WORKER_THREADS_ENV, value);
            }
            Self { previous }
        }

        fn unset() -> Self {
            let previous = std::env::var(WORKER_THREADS_ENV).ok();
            unsafe {
                std::env::remove_var(WORKER_THREADS_ENV);
            }
            Self { previous }
        }
    }

    impl Drop for EnvRestore {
        fn drop(&mut self) {
            // SAFETY: same lock as `set` / `unset`; restoring the previous
            // value so the env does not leak to later tests.
            unsafe {
                match &self.previous {
                    Some(val) => std::env::set_var(WORKER_THREADS_ENV, val),
                    None => std::env::remove_var(WORKER_THREADS_ENV),
                }
            }
        }
    }

    #[test]
    fn unset_stair_tokio_worker_threads_is_ok_none() {
        let _lock = env_lock();
        let _env = EnvRestore::unset();
        assert_eq!(parse_tokio_worker_threads(), Ok(None));
    }

    #[test]
    fn stair_tokio_worker_threads_two_is_ok_some_two() {
        let _lock = env_lock();
        let _env = EnvRestore::set("2");
        assert_eq!(parse_tokio_worker_threads(), Ok(Some(2)));
    }

    #[test]
    fn empty_zero_non_integer_negative_stair_tokio_worker_threads_are_err() {
        let _lock = env_lock();
        for raw in ["", "0", "nope", "-1"] {
            let _env = EnvRestore::set(raw);
            assert!(parse_tokio_worker_threads().is_err(), "{raw:?} must be Err");
        }
    }
}
