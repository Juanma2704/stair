# stair-rt

The process shell for Stair **controller / worker (or similar) node
binaries** under the RisingWave-replacement direction: homogeneous workers,
many jobs per process, gRPC control plane later (not in this crate).

One multi-thread Tokio runtime, a root `CancellationToken`, SIGINT/SIGTERM
handling, load-bearing vs disposable Runs spawn, Completes jobs
(`TemporaryJob`), and a catch-unwind boundary for job/actor panics. Bootstrap
and join only — no scheduling, catalog, gRPC, or six-status lifecycle mailbox.

Actors are anonymous hosted work; this crate is the process shell that hosts
them (`impl/phases/phase-1/indexing/risingwave/job-fragment-actor-model.md`).

## API

| Item | Role |
|---|---|
| `run_process(f)` | panic hook → build runtime (`STAIR_TOKIO_WORKER_THREADS` or Tokio default) → `block_on(f(root_token))` → exit. Diverges. |
| `ServiceTask::spawn_child(name, parent, f)` | **Load-bearing** spawn: child token; unexpected end is fatal *by caller policy* |
| `ServiceTask::spawn_temporary(name, parent, f)` | **Disposable Runs** spawn: child token; `Output = ()`; end is routine (job/actor slot). No catch-unwind at launch. |
| `ServiceTask::spawn(...)` | Alias for `spawn_child` (prefer the explicit names) |
| `ServiceTask::shutdown(self)` | `cancel()` then `handle.await`; returns `Result<(), JoinError>` |
| `TemporaryJob::spawn(name, parent, f)` | **Completes** spawn: child token, catch-unwind included; `JoinHandle<Result<T, JobPanic>>` is the result socket |
| `TemporaryJob::join(self)` | Wait for `T` **without** cancelling. Not a `select!` loop arm. |
| `TemporaryJob::shutdown` / `shutdown_within` | Cancel, then join (abort on grace expiry) |
| `JobPanic` / `JobError` | Completes panic (`Display` from payload) or abort |
| `catch_unwind_async(fut)` | Runs-slot panic boundary → `Result`; suppresses abort-on-panic while active. Completes jobs get this from `TemporaryJob::spawn`. |
| `catch_unwind(f)` / `is_catching_unwind()` | Sync counterpart + hook predicate |
| `init_tracing()` | `fmt` subscriber filtered by `RUST_LOG` (default `info`) |
| `set_panic_hook()` | default hook, then **abort** unless `is_catching_unwind()` |
| `CancellationToken`, `JoinError` | re-exported from `tokio-util` / `tokio` |

`run_process` exits **without** waiting for background tasks — RisingWave's
documented `main_okk` contract. Joining is `f`'s responsibility: hold a
`ServiceTask` per load-bearing / Runs unit and `shutdown().await` them in
reverse start order before returning. Completes jobs are `TemporaryJob`;
take `T` with `join(self)`, or park `join()` in a `FuturesUnordered` and
`select!` on `joins.next()` — never on `join` itself (dropping a `select!`
loser detaches the handle).

### Spawn policy

Both spawn kinds use `parent.child_token()`, so cancelling the root token on
SIGINT/SIGTERM still stops every task. The kind is the supervision intent
(Arroyo `child` vs `clone_temporary`):

- **Load-bearing** (`spawn_child`): admin / health / future gRPC session owner.
  If it dies unexpectedly, the **binary** should treat that as fatal (caller
  decides how — this crate does not exit for you).
- **Disposable Runs** (`spawn_temporary`): one job/actor slot (`()`). Ending is
  routine; restart or report failure without exiting the process.
- **Completes** (`TemporaryJob::spawn`): run a unit of work and return `T`.
  Catch-unwind is inside spawn. Do not invent a channel for `T`.

### Panic boundary

Process default remains **abort-on-panic**. Completes jobs get
`catch_unwind_async` from `TemporaryJob::spawn`; a panic is `JobError::Panicked`,
not `JoinError::is_panic`. Runs slots still wrap **per phase** in the body so a
missed catch remains a process abort, not a silent `()`. Do **not** wrap the
entire `run_process` future — that would disable abort for real process bugs.

Completes — spawn, run, `join(self)` for `T`. No channel:

```rust
use stair_rt::{CancellationToken, JobError, TemporaryJob};

async fn run_once(shutdown: CancellationToken) -> Result<i32, JobError> {
    let job = TemporaryJob::spawn("compute", &shutdown, |_cancel| async { 42 });
    job.join().await
}
```

Runs — `spawn_temporary` plus a catch-unwind **in the body** (not at launch):

```rust
use stair_rt::{catch_unwind_async, CancellationToken, ServiceTask};

async fn run_worker(shutdown: CancellationToken) {
    let job = ServiceTask::spawn_temporary("job-1", &shutdown, |_token| async move {
        match catch_unwind_async(async {
            // actor / job body
        }).await {
            Ok(()) => {}
            Err(_payload) => {
                // job failure — restart or report; do not exit the process
            }
        }
    });

    shutdown.cancelled().await;
    let _ = job.shutdown().await;
}
```

Demo: `cargo run -p stair-rt --example heartbeat`. Ctrl-C drains and exits 0;
a second Ctrl-C exits 1 without finishing the drain. Heartbeat is load-bearing
(`spawn_child`).

## Worker threads and fairness split

Worker count is `STAIR_TOKIO_WORKER_THREADS`, read inside `run_process`:

| Value | Effect |
|---|---|
| Unset | Do not call `Builder::worker_threads`. Tokio's default (available parallelism / all cores) stays. |
| Integer `n >= 1` | `Builder::worker_threads(n)`. |
| Empty, `0`, non-integer, negative | Boot failure (panic), same class as "runtime must be buildable." |

No `RW_` / `TOKIO_` alias. No release-build floor of 4. Thread name stays
`stair-main`. No `max_blocking_threads` knob.

Tokio **may** take every core **per process** unless the operator sets the
env (typically `1` or `2` per binary on an 8-core laptop running controller +
worker + rust-analyzer). The shell exposes the lever; it does not silently
leave a core.

Fast-tokio checklist placement:

| Row | Placement | Why not the other |
|---|---|---|
| Product metric named; do not enforce 10–100 µs polls | **Out of scope** as an SLO (none exists). **Shell law:** do not encode that guideline as a crate invariant or a test. | A fake P99 would license poll cosmetics the skill forbids. |
| Fairness: ready-loops yield (or batch a streak, then yield) | **Caller law** | The pipelined readers live in bins / domain crates, not `stair-rt`. |
| Batching: no tiny `spawn` / tiny `tokio::fs` / `spawn_blocking` storms | **Caller law** for work shape. **Shell law:** the shell itself does not spawn micro-tasks and does not add a `max_blocking_threads` knob. | Spawn grain is not a crate invariant (`task.rs`). Policing callers from rt would be a second scheduler. |
| Short CPU work on workers, not default `spawn_blocking` | **Caller law** | The shell does no application CPU work. |
| No sync lock across await / I/O / flush (watch FutureLock) | **Caller law** for application locks. **Shell law:** `stair-rt` must not hold a sync mutex across `.await` (it currently does not). | The sites that flush under a lock are not in this crate. |
| Fan-out bounded (`Semaphore` or fixed pool) | **Caller law** | The shell does not open downstream connections. Thousands of tiny `tokio::spawn`s are a **caller** bug, not a shell bug. |
| Global queue / work scheduled off a Tokio worker | **Shell law:** one constructor, Tokio’s default blocking pool. **Caller law:** do not spawn extra runtimes; do not treat a non-Tokio thread as a cheap scheduler (it hits the global queue). | A second runtime is a new D-decision, not a casual add (`task.rs`). |
| Isolation: noisy threads/processes off Tokio cores; not every core | **Shell law:** who decides worker count is the operator, via `STAIR_TOKIO_WORKER_THREADS`. **Out of scope:** cgroups, affinity, niceness, pinning appender threads. | Pinning inside `run_process` is a “know better” trick without a colocation fact. OS isolation is deploy, not rt. |
| Long poll / extra runtime / ~50 µs spin | **Out of scope** as product defaults. Extra runtimes stay forbidden unless a later spec replaces the one-runtime law. | Tricks only when you know better. |

`run_until_signalled`’s `select! { biased; }` stays **signal handling**. This
crate does not rewrite that loop for fairness. Log `fmt` I/O on the logging
worker is accepted shell debt; callers must not install a second subscriber
to “fix” it.

## Testing

Per-crate Cargo layout (not a workspace-wide `tests/` folder):

| Layer | Where | Role |
|---|---|---|
| Unit | `src/*` → `#[cfg(test)]` | private + public edge cases (`ServiceTask`, `catch_unwind_*`) |
| Integration | `tests/*.rs` | public API only — composition a binary would use |
| Example | `examples/` | manual signal/drain demo; `run_process` / panic abort stay here |

```bash
cargo test -p stair-rt
```

## Taken from RisingWave / Arroyo

Reimplemented from the sources below (read, not vendored; no `inspiration/`
path dependency). Decisions per
`impl/phases/phase-1/indexing/core-service-tokio-shape.md` §B.

| Piece | Source | Delta |
|---|---|---|
| `main_okk` shape: pre-runtime setup, one `Builder::new_multi_thread`, `block_on`, single exit-code site | RW `src/utils/runtime/src/lib.rs:69-184` | RW `RW_WORKER_THREADS` / `TOKIO_WORKER_THREADS` aliases and `MIN_WORKER_THREADS` floor stay dropped; Stair named env `STAIR_TOKIO_WORKER_THREADS` is the replacement (unset = Tokio default, no MIN floor). Also dropped deadlock detector, profiler, crypto provider |
| `select! { biased; }` over SIGINT/SIGTERM, nested `select!` for the second SIGINT | RW `.../lib.rs:135-168` | stable `std::process::exit` instead of nightly `ExitCode::exit_process` |
| Abort-on-panic hook + `is_catching_unwind` escape | RW `panic_hook.rs:17-36`, `common/.../panic.rs` | stable `take_hook`/`set_hook`; minimal `catch_unwind_async` (no await-tree dump) |
| `Service` = name + `JoinHandle` + token; `shutdown` = `cancel(); await` | RW `src/cmd_all/src/standalone.rs:183-231` | no per-service runtime; `shutdown` returns the `JoinError` |
| Load-bearing vs disposable spawn | Arroyo `phase-1/arroyo/worker-supervision.md` §3 (`child` / `clone_temporary`) | token wiring is always `child_token()`; kind is API/docs (no Drop-cancels-process) |

Not taken: `BackgroundShutdownRuntime`
(`src/common/src/util/runtime.rs`) — only needed if a subsystem ends up owning
a nested runtime. Not taken: jemalloc, RW deadlock detector, gRPC / Assigner /
JobSpec.

## What does *not* live here

- gRPC control streams, job scheduling, fragment/actor catalog
- Six-status lifecycle actor / mailbox (kill list; no crate)
- Nested Tokio runtimes

Node binaries compose this shell with higher-level crates for those concerns.
Admin/health can be a `spawn_child` under the root token; keep HTTP/metrics
deps out of this crate (spawn from the binary).
