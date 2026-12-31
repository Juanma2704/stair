// SPDX-License-Identifier: Apache-2.0
//! The Tokio runtime the process runs on, read on each scrape: workers, live tasks and the
//! global queue (saturation of the scheduler). Only Tokio's stable metrics are read.

use prometheus_client::collector::Collector;
use prometheus_client::encoding::{DescriptorEncoder, EncodeMetric};
use prometheus_client::metrics::gauge::ConstGauge;
use tokio::runtime::Handle;

#[derive(Debug)]
pub(crate) struct RuntimeCollector(Handle);

impl RuntimeCollector {
    pub(crate) fn new(handle: Handle) -> Self {
        RuntimeCollector(handle)
    }
}

impl Collector for RuntimeCollector {
    fn encode(&self, mut encoder: DescriptorEncoder) -> Result<(), std::fmt::Error> {
        let metrics = self.0.metrics();
        let gauges = [
            (
                "tokio_workers",
                "Worker threads of the Tokio runtime",
                metrics.num_workers(),
            ),
            (
                "tokio_alive_tasks",
                "Tasks alive on the Tokio runtime",
                metrics.num_alive_tasks(),
            ),
            (
                "tokio_global_queue_depth",
                "Tasks waiting in the Tokio global queue",
                metrics.global_queue_depth(),
            ),
        ];
        for (name, help, value) in gauges {
            let metric = ConstGauge::new(value as i64);
            metric.encode(encoder.encode_descriptor(name, help, None, metric.metric_type())?)?;
        }
        Ok(())
    }
}
