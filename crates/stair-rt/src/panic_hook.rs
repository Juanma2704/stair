// SPDX-License-Identifier: Apache-2.0
use std::sync::Once;

use crate::catch_unwind::is_catching_unwind;

static INSTALLED: Once = Once::new();

/// Install the process-wide panic hook: run the default hook (backtrace), then
/// abort — unless the panic is inside a [`crate::catch_unwind_async`] /
/// [`crate::catch_unwind`] scope.
///
/// Aborting is the RisingWave default
/// (`inspiration/risingwave/src/utils/runtime/src/panic_hook.rs:32-34`): a
/// panic on any thread may have left shared state half-mutated, so the process
/// must not keep serving. The exception is a task-local catch-unwind scope
/// (`inspiration/risingwave/src/common/src/util/panic.rs`): when
/// [`crate::is_catching_unwind`] is true, the hook still prints the panic but
/// does **not** abort, so the boundary can return the failure to the caller.
///
/// Do not "fix" abort-on-panic by removing this hook. Opt out only at a
/// job/actor boundary via [`crate::catch_unwind_async`].
///
/// Called by [`run_process`](crate::run_process); calling it again is a no-op.
pub fn set_panic_hook() {
    INSTALLED.call_once(|| {
        // RisingWave uses the nightly `panic::update_hook`; `take_hook` +
        // `set_hook` is the stable equivalent.
        let default_hook = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            default_hook(info);

            if !is_catching_unwind() {
                std::process::abort();
            }
        }));
    });
}
