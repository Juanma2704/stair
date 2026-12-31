// SPDX-License-Identifier: Apache-2.0
//! The fixed bucket sets (architecture D4). Four sets for the whole product, so a dashboard
//! reads every latency histogram with one scale and a bucket change is one edit here. Each set is
//! small (at most 17 bounds): a histogram costs one series per bound per label set.

use prometheus_client::metrics::histogram::Histogram;

/// Request and query latency, 100 µs to 30 s: HTTP routes, Postgres calls, authorization checks,
/// Flight queries. The low end is the benchmark contract's (P13.8 M-requirements): a cached
/// authorization check answers in well under a millisecond.
pub const LATENCY: &[f64] = &[
    0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5,
    5.0, 10.0, 30.0,
];

/// Background work latency and data age, 10 ms to 10 min: Iceberg commits, compaction rounds,
/// reconcile passes, freshness at commit.
pub const SLOW_LATENCY: &[f64] = &[
    0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0, 600.0,
];

/// Payload sizes, 256 B to 256 MiB, by powers of four.
pub const BYTES: &[f64] = &[
    256.0,
    1024.0,
    4096.0,
    16384.0,
    65536.0,
    262_144.0,
    1_048_576.0,
    4_194_304.0,
    16_777_216.0,
    67_108_864.0,
    268_435_456.0,
];

/// Rows per batch or per request, 1 to 1 M, by powers of ten (and halves).
pub const BATCH_ROWS: &[f64] = &[
    1.0,
    10.0,
    50.0,
    100.0,
    500.0,
    1000.0,
    5000.0,
    10_000.0,
    100_000.0,
    1_000_000.0,
];

/// A histogram over one of the sets above.
pub fn histogram(buckets: &'static [f64]) -> Histogram {
    Histogram::new(buckets.iter().copied())
}

/// A histogram over [`LATENCY`], usable as a `Family` constructor.
pub fn latency() -> Histogram {
    histogram(LATENCY)
}

/// A histogram over [`SLOW_LATENCY`], usable as a `Family` constructor.
pub fn slow_latency() -> Histogram {
    histogram(SLOW_LATENCY)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metrics_bucket_sets_are_sorted_and_small() {
        for set in [LATENCY, SLOW_LATENCY, BYTES, BATCH_ROWS] {
            assert!(set.len() <= 17);
            assert!(set.windows(2).all(|pair| pair[0] < pair[1]), "{set:?}");
        }
    }
}
