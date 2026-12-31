// SPDX-License-Identifier: Apache-2.0
//! Application metrics for every Stair process (P13.9).
//!
//! One registry per process, filled once at boot: each crate that measures something owns a
//! `LazyLock` static of its own metric struct and registers it here on first touch (the
//! RisingWave `GLOBAL_*_METRICS` shape). A process calls each crate's `metrics::init()` at boot,
//! which registers every family and primes its failure series with a zero, so an alert on a
//! failure rate has a series to read before the first failure (M-7). A labelled family that has
//! seen no event and has no primed series is not on the page yet.
//!
//! Rules every family follows (architecture D2 to D5):
//! - Names are `stair_<component>_<what>_<unit>`. Counters end in `_total` (added by the
//!   client), durations are seconds, sizes are bytes.
//! - Label sets are typed structs with enum values, so a label can only hold a value the code
//!   names. The only free-text label value is an HTTP route template (`MatchedPath`), which the
//!   router bounds. No org, table, principal, SQL text, token or address is ever a label.
//! - Every operation counts its failures beside its successes, with an `outcome` label.

mod buckets;
mod exporter;
mod labels;
mod lint;
mod process;
mod runtime;

use std::sync::{LazyLock, Mutex, MutexGuard, PoisonError};
use std::time::Instant;

pub use prometheus_client;
pub use prometheus_client::encoding::{EncodeLabelSet, EncodeLabelValue};
pub use prometheus_client::metrics::counter::Counter;
pub use prometheus_client::metrics::family::Family;
pub use prometheus_client::metrics::gauge::Gauge;
pub use prometheus_client::metrics::histogram::Histogram;
pub use prometheus_client::registry::{Registry, Unit};

pub use buckets::{BATCH_ROWS, BYTES, LATENCY, SLOW_LATENCY, histogram, latency, slow_latency};
pub use exporter::{
    Exporter, ExporterConfig, ExporterError, LISTEN_ENV, TOKEN_NAME_ENV, TokenDigest, serve,
};
pub use labels::{Edition, Outcome, OutcomeLabels};
pub use lint::{assert_clean, violations};

/// Every metric name starts with this, so one Prometheus job reads one product.
pub const PREFIX: &str = "stair";

static REGISTRY: LazyLock<Mutex<Registry>> =
    LazyLock::new(|| Mutex::new(Registry::with_prefix(PREFIX)));

/// The process registry, for registration at boot or in a `LazyLock`. Never held across an
/// await, and never touched on a hot path: hot paths hold their metric handles.
pub fn registry() -> MutexGuard<'static, Registry> {
    REGISTRY.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The scrape page in the Prometheus text format (0.0.4).
pub fn encode() -> String {
    let mut out = String::new();
    let registry = registry();
    // Writing into a String cannot fail; a collector that fails leaves a partial page.
    if let Err(error) = prometheus_client::encoding::prometheus_text::encode(&mut out, &registry) {
        tracing::warn!(%error, "metrics page could not be encoded in full");
    }
    out
}

/// Registers what every process exposes: build info, process resources (Linux) and the Tokio
/// runtime it runs on. Call once from the process's async entry, inside its runtime.
/// `component` is the binary (`table_api`, `controller`, `worker`, `mcp_http`).
pub fn init_process(component: &'static str, edition: Edition) {
    let mut registry = registry();
    let info = prometheus_client::metrics::info::Info::new(vec![
        ("component", component),
        ("version", env!("CARGO_PKG_VERSION")),
        ("edition", edition.as_str()),
    ]);
    registry.register("build", "Build of this process; always 1", info);
    registry.register_collector(Box::new(process::ProcessCollector::new()));
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        registry.register_collector(Box::new(runtime::RuntimeCollector::new(handle)));
    }
}

/// Measures one operation: seconds from `start()` to `observe()`. Dropping it unobserved
/// records nothing, so an early return never reports a duration it did not measure.
#[derive(Clone, Copy, Debug)]
pub struct Timer(Instant);

impl Timer {
    /// Starts now.
    pub fn start() -> Self {
        Timer(Instant::now())
    }

    /// Seconds since start.
    pub fn seconds(&self) -> f64 {
        self.0.elapsed().as_secs_f64()
    }

    /// Records the elapsed seconds in `histogram`.
    pub fn observe(self, histogram: &Histogram) {
        histogram.observe(self.seconds());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metrics_page_carries_build_info_and_prefix() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async { init_process("test", Edition::Open) });
        let page = encode();
        assert!(page.contains("stair_build_info{"), "{page}");
        assert!(page.contains("component=\"test\""), "{page}");
        assert!(page.contains("edition=\"open\""), "{page}");
        assert!(page.contains("stair_tokio_workers"), "{page}");
        if cfg!(target_os = "linux") {
            assert!(
                page.contains("stair_process_resident_memory_bytes"),
                "{page}"
            );
            assert!(page.contains("stair_process_cpu_seconds_total"), "{page}");
        }
    }

    #[test]
    fn metrics_timer_observes_once() {
        let histogram = histogram(LATENCY);
        Timer::start().observe(&histogram);
        let mut registry = Registry::default();
        registry.register("t", "t", histogram);
        let mut page = String::new();
        prometheus_client::encoding::prometheus_text::encode(&mut page, &registry).unwrap();
        assert!(page.contains("t_count 1"), "{page}");
    }
}
