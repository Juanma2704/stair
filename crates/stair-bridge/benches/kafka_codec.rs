// SPDX-License-Identifier: Apache-2.0
//! Kafka key/value codecs (RW `protobuf_bench` / JSON encode, no broker).
//!
//! ```text
//! cargo bench -p stair-bridge --features kafka --bench kafka_codec -- --quick
//! ```

use std::hint::black_box;

use criterion::{Criterion, criterion_group, criterion_main};
use serde_json::json;
use stair_bridge::{Codec, Payload, Topic, TopicName};

fn bench_codec(c: &mut Criterion) {
    let topic = Topic::new(TopicName::new("acme.temp"))
        .with_key(Codec::Str)
        .with_value(Codec::Json);
    let key = Payload::Str("M1".into());
    let value = Payload::Json(json!({
        "event_id": "temp",
        "value": 21.5,
        "machine": "M1",
        "_record_id": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
    }));

    let mut group = c.benchmark_group("kafka_codec");
    group.sample_size(40);
    group.bench_function("serialize_json", |b| {
        b.iter(|| {
            let msg = topic
                .serialize(black_box(Some(&key)), black_box(&value))
                .expect("ser");
            black_box(msg.value.as_ref().map(|b| b.len()))
        });
    });
    group.finish();
}

criterion_group!(benches, bench_codec);
criterion_main!(benches);
