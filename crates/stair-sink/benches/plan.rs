// SPDX-License-Identifier: Apache-2.0
//! Write planner over N events (RW sink-bench CPU half: plan, no socket).
//!
//! ```text
//! cargo bench -p stair-sink --bench plan -- --quick
//! ```

use std::hint::black_box;

use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use serde_json::json;
use stair_sink::{KeySpec, plan_events};
use stair_stream::Event;

fn events(n: usize) -> Vec<Event> {
    (0..n)
        .map(|i| {
            Event::from_msg(json!({
                "event_id": "temp",
                "value": 21.5,
                "machine": format!("M{i}")
            }))
            .expect("from_msg")
        })
        .collect()
}

fn bench_plan(c: &mut Criterion) {
    let mut group = c.benchmark_group("sink_plan");
    group.sample_size(30);
    for n in [1usize, 64, 256] {
        let batch = events(n);
        group.bench_with_input(BenchmarkId::new("plan_events", n), &batch, |b, batch| {
            b.iter(|| {
                let plan = plan_events(black_box(batch), black_box(&KeySpec::None));
                black_box(plan.writes.len())
            });
        });
    }
    group.finish();
}

criterion_group!(benches, bench_plan);
criterion_main!(benches);
