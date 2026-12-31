// SPDX-License-Identifier: Apache-2.0
//! Row encode: [`Event::from_msg`] + [`DataPoint`] JSON (RW `bench_encoding`).
//!
//! ```text
//! cargo bench -p stair-stream --bench row -- --quick
//! ```

use std::hint::black_box;

use criterion::{Criterion, criterion_group, criterion_main};
use serde_json::{Value, json};
use stair_stream::{DataPoint, Event};

fn event() -> Event {
    Event::from_msg(json!({
        "event_id": "temp",
        "value": 21.5,
        "machine": "M1"
    }))
    .expect("from_msg")
}

fn bench_row(c: &mut Criterion) {
    let payload = json!({
        "event_id": "temp",
        "value": 21.5,
        "machine": "M1"
    });
    let ev = event();

    let mut group = c.benchmark_group("stream_row");
    group.sample_size(40);

    group.bench_function("from_msg", |b| {
        b.iter(|| {
            black_box(Event::from_msg(black_box(payload.clone())).expect("ok"));
        });
    });

    group.bench_function("datapoint_json", |b| {
        b.iter(|| {
            let point = DataPoint::from_event(black_box(&ev));
            let v: Value = serde_json::to_value(&point).expect("json");
            black_box(v)
        });
    });

    group.finish();
}

criterion_group!(benches, bench_row);
criterion_main!(benches);
