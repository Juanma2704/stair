// SPDX-License-Identifier: Apache-2.0
//! CPU: Sink `parse_rw_row`.
//!
//! ```text
//! cargo bench -p stair-worker --bench sink_parse --features bench
//! ```

use std::hint::black_box;

use criterion::{Criterion, criterion_group, criterion_main};
use serde_json::{Map, Value, json};
use stair_worker::bench_api::parse_sink_event;

fn row() -> Map<String, Value> {
    let Value::Object(map) = json!({
        "event_id": "state",
        "organization_id": "acme",
        "value": "PR",
        "machine_id": "M1"
    }) else {
        unreachable!("object");
    };
    map
}

fn bench_sink_parse(c: &mut Criterion) {
    let row = row();

    let mut group = c.benchmark_group("sink_cpu");
    group.sample_size(40);
    group.bench_function("parse_rw_row", |b| {
        b.iter(|| {
            let event = parse_sink_event(black_box(&row), "acme");
            black_box(event.event_id.len())
        });
    });
    group.finish();
}

criterion_group!(benches, bench_sink_parse);
criterion_main!(benches);
