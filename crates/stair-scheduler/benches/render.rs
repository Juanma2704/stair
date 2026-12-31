// SPDX-License-Identifier: Apache-2.0
//! L8 budget: 1 000 instances × 50 workers × 10 000 partitions.
//!
//! Cold render and the `inputs_digest` skip-cache path are measured separately
//! — K-9's claim is that the unconditional 10s tick is affordable because the
//! no-op path is a hash comparison.

use std::hint::black_box;
use std::num::NonZeroU32;
use std::time::Instant;

use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use stair_scheduler::*;

const INSTANCES: u32 = 1_000;
const WORKERS: u32 = 50;
const PARTITIONS: u32 = 10_000;
const SPECS: u32 = 10;
const INSTANCES_PER_SPEC: u32 = INSTANCES / SPECS;
const PARTITIONS_PER_SPEC: u32 = PARTITIONS / SPECS;

fn scale_cluster() -> (Vec<SpecShape>, Inventory) {
    let specs: Vec<SpecShape> = (0..SPECS)
        .map(|i| {
            let n = INSTANCES_PER_SPEC;
            let p = PARTITIONS_PER_SPEC;
            SpecShape {
                spec_id: SpecId::new(100 + i),
                scope_id: ScopeId::new(i),
                parallelism_policy: ParallelismPolicy::Partitioned(NonZeroU32::new(n).expect("n")),
                max_parallelism: None,
                source: Some(SourceShape::bound(
                    TopicName::new(format!("topic-{i}")),
                    (0..p).map(PartitionId::new).collect(),
                )),
            }
        })
        .collect();
    let inv: Inventory = (0..WORKERS)
        .map(|w| (WorkerId::new(w), WorkerSlots::new(2).expect("slots")))
        .collect();
    (specs, inv)
}

fn bench_render(c: &mut Criterion) {
    let (specs, inv) = scale_cluster();
    let input = RenderInput { specs: &specs };

    let mut group = c.benchmark_group("scheduler_l8");
    group.sample_size(30);

    group.bench_function(BenchmarkId::new("cold_render", "1k_x_50_x_10k"), |b| {
        b.iter(|| {
            let plan = render(black_box(&input), black_box(&inv));
            black_box(plan.inputs_digest())
        });
    });

    let digest = inputs_digest(&input, &inv);
    group.bench_function(BenchmarkId::new("skip_cache", "digest_eq"), |b| {
        b.iter(|| {
            let now = inputs_digest(black_box(&input), black_box(&inv));
            if Some(now) == Some(digest) {
                black_box(now)
            } else {
                black_box(render(&input, &inv).inputs_digest())
            }
        });
    });

    group.finish();
}

/// Wall-clock percentiles for the report-back. Criterion's CI is a mean
/// interval; L8 is a p95 budget, so we also sample directly.
fn print_percentiles() {
    let (specs, inv) = scale_cluster();
    let input = RenderInput { specs: &specs };

    for _ in 0..8 {
        let _ = render(&input, &inv);
    }

    let mut cold = Vec::with_capacity(80);
    for _ in 0..80 {
        let t0 = Instant::now();
        let plan = render(&input, &inv);
        cold.push(t0.elapsed());
        std::hint::black_box(plan.inputs_digest());
    }
    cold.sort();

    let digest = inputs_digest(&input, &inv);
    let mut skip = Vec::with_capacity(200);
    for _ in 0..200 {
        let t0 = Instant::now();
        let now = inputs_digest(&input, &inv);
        assert_eq!(now, digest);
        skip.push(t0.elapsed());
    }
    skip.sort();

    fn pct(samples: &[std::time::Duration], p: f64) -> std::time::Duration {
        let idx = ((samples.len() as f64 - 1.0) * p).round() as usize;
        samples[idx]
    }

    eprintln!(
        "L8 cold-render n={} p50={:?} p95={:?} p99={:?} (budget p95 <= 25ms)",
        cold.len(),
        pct(&cold, 0.50),
        pct(&cold, 0.95),
        pct(&cold, 0.99),
    );
    eprintln!(
        "L8 skip-cache  n={} p50={:?} p95={:?} p99={:?}",
        skip.len(),
        pct(&skip, 0.50),
        pct(&skip, 0.95),
        pct(&skip, 0.99),
    );

    let p95 = pct(&cold, 0.95);
    assert!(
        p95.as_secs_f64() * 1000.0 <= 25.0,
        "L8 p95 cold render {p95:?} exceeds 25ms"
    );
}

fn bench_with_percentiles(c: &mut Criterion) {
    bench_render(c);
    print_percentiles();
}

criterion_group!(benches, bench_with_percentiles);
criterion_main!(benches);
