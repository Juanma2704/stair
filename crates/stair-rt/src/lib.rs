// SPDX-License-Identifier: Apache-2.0
//! Process shell for Stair node binaries under the RisingWave-replacement
//! direction: one multi-thread Tokio runtime, a root `CancellationToken`,
//! SIGINT/SIGTERM handling, load-bearing vs disposable spawn, Completes
//! jobs ([`TemporaryJob`]), and a catch-unwind job boundary.
//!
//! Homogeneous workers host many jobs per process; gRPC control plane,
//! scheduling, and catalog live elsewhere. This crate is bootstrap and join
//! only — not a six-status lifecycle mailbox.
//!
//! Shaped by RisingWave's `main_okk` (single `Builder::new_multi_thread` ->
//! `block_on` -> one exit-code site) and ordered-join contract
//! (`Service::shutdown` = `cancel(); main_task.await`), plus Arroyo's
//! `child` / `clone_temporary` spawn policy, per
//! `impl/phases/phase-0/indexing/core-service-tokio-shape.md` §B and
//! `impl/phases/phase-0/indexing/arroyo/worker-supervision.md` §3.
//!
//! Reimplemented, not vendored. Cited sources:
//! `inspiration/risingwave/src/utils/runtime/src/lib.rs:69-184` (`main_okk`),
//! `.../src/panic_hook.rs:17-36` (`set_panic_hook`),
//! `inspiration/risingwave/src/common/src/util/panic.rs` (catch-unwind flag),
//! `inspiration/risingwave/src/cmd_all/src/standalone.rs:183-231` (`Service`).
//!
//! Every binary's entrypoint is expected to be
//! `fn start(opts, shutdown: CancellationToken) -> BoxFuture<'static, ()>`
//! (§B, `cmd-entry.md` §3), handed to [`run_process`].

#![warn(missing_docs)]

mod auth_mode;
mod catch_unwind;
mod deployment;
mod job;
mod logging;
mod panic_hook;
mod process;
mod task;

pub use auth_mode::{AuthMode, AuthModeError};
pub use catch_unwind::{CatchUnwind, catch_unwind, catch_unwind_async, is_catching_unwind};
pub use deployment::Deployment;
pub use job::{JobError, JobPanic, TemporaryJob};
pub use logging::init_tracing;
pub use panic_hook::set_panic_hook;
pub use process::{QUERY_STACK_BYTES, run_process};
pub use task::{ServiceTask, StopOutcome};

pub use tokio::task::JoinError;
pub use tokio_util::sync::CancellationToken;
