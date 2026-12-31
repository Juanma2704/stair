// SPDX-License-Identifier: Apache-2.0
//! Request metering (P20.1 D4, D7): the layer counts, and the flusher reports every five
//! minutes over `ReportUsage`.

mod classify;
pub(crate) mod layer;
pub(crate) mod route;

use std::sync::Arc;
use std::time::SystemTime;

use stair_control::usage::ControlUsageSink;
use stair_usage::{
    Counters, Flusher, InstanceId, Producer, ProducerKind, SystemClock, until_next_window,
};
use tokio_util::sync::CancellationToken;

use crate::Controller;

/// Response extension: the reply came from an `Idempotency-Key` replay and is not counted (UM-6).
#[derive(Clone, Copy, Debug)]
pub(crate) struct Replayed;

/// This process's flusher over the controller.
pub(crate) fn flusher(counters: Arc<Counters>, control: Controller) -> Flusher {
    let producer = Producer {
        kind: ProducerKind::TableApi,
        instance: InstanceId::random(),
    };
    Flusher::new(
        counters,
        producer,
        Arc::new(ControlUsageSink(control)),
        Arc::new(SystemClock),
    )
}

/// Ticks at each five-minute mark until `stop`, then flushes the open window.
pub(crate) async fn flush_every_window(flusher: Flusher, stop: CancellationToken) {
    loop {
        tokio::select! {
            () = stop.cancelled() => break,
            () = tokio::time::sleep(until_next_window(SystemTime::now())) => {}
        }
        flusher.tick().await.warn_on_loss();
    }
    flusher.close().await.warn_on_loss();
}
