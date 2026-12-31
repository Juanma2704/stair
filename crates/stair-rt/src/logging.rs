// SPDX-License-Identifier: Apache-2.0
use tracing_subscriber::EnvFilter;

/// Install a `fmt` subscriber filtered by `RUST_LOG` (default `info`).
///
/// Call it before [`run_process`](crate::run_process), the way RisingWave
/// initialises logging before `main_okk`
/// (`inspiration/risingwave/src/cmd/src/lib.rs:40-63`) — the runtime does not
/// do it for you, because a binary may want its own layers.
///
/// Event formatting and I/O run on the Tokio worker that logged. That is
/// accepted shell debt, not a caller bug: do not install a second global
/// subscriber to "fix" fairness. If log I/O later moves off workers, that
/// change lands here, and that thread is not a Tokio worker.
///
/// A no-op if a global subscriber is already installed. Python's
/// `setup_logging` re-configured on every `RELOAD`
/// (`python-engine/core/service/service.py:199`); that path is on the kill
/// list. A config change is a new `config_blob` and a stop-then-start.
pub fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();
}
