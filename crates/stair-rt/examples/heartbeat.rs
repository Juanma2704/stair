// SPDX-License-Identifier: Apache-2.0
//! Demo of the process shell: `cargo run -p stair-rt --example heartbeat`.
//!
//! Ctrl-C (or `kill -TERM <pid>`) cancels the root token; the heartbeat task
//! logs, drains for 500ms, and `main` only returns once the join completes —
//! so "heartbeat drained" must always appear before the process exits. A
//! second Ctrl-C during the drain force-exits with code 1.
//!
//! Heartbeat is load-bearing (`spawn_child`): if it died unexpectedly, a real
//! node binary would treat that as fatal.

use std::time::Duration;

use stair_rt::ServiceTask;

fn main() -> ! {
    stair_rt::init_tracing();

    stair_rt::run_process(|shutdown| async move {
        let heartbeat = ServiceTask::spawn_child("heartbeat", &shutdown, |token| async move {
            loop {
                tokio::select! {
                    () = token.cancelled() => {
                        tracing::info!("heartbeat cancelled, draining");
                        tokio::time::sleep(Duration::from_millis(500)).await;
                        tracing::info!("heartbeat drained");
                        return;
                    }
                    () = tokio::time::sleep(Duration::from_secs(1)) => {
                        tracing::info!("tick");
                    }
                }
            }
        });

        shutdown.cancelled().await;

        if let Err(err) = heartbeat.shutdown().await {
            tracing::error!(error = %err, "heartbeat task did not join cleanly");
        }
    })
}
