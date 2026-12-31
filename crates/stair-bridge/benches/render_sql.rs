// SPDX-License-Identifier: Apache-2.0
//! DDL / INSERT string render (RW `sqlparser_bench`, generate not parse).
//!
//! ```text
//! cargo bench -p stair-bridge --bench render_sql -- --quick
//! ```

use std::hint::black_box;

use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use stair_bridge::{
    Column, ColumnName, ColumnType, KafkaConnect, ObjectName, SchemaName, TopicName, Value,
    render_insert, render_source_stream_table, render_stream_workflow_mv,
};

fn columns() -> Vec<Column> {
    vec![
        Column::new(ColumnName::new("_record_id"), ColumnType::Varchar),
        Column::new(ColumnName::new("ts"), ColumnType::BigInt),
        Column::new(ColumnName::new("temp"), ColumnType::DoublePrecision),
        Column::new(ColumnName::new("machine"), ColumnType::Varchar),
    ]
}

fn insert_rows(n: usize) -> Vec<Vec<Value>> {
    (0..n)
        .map(|i| {
            vec![
                Value::Text(format!("r-{i}")),
                Value::BigInt(1_700_000_000_000),
                Value::Float(21.5),
                Value::Text(format!("M{i}")),
            ]
        })
        .collect()
}

fn bench_render(c: &mut Criterion) {
    let cols = columns();
    let names: Vec<ColumnName> = cols.iter().map(|c| c.name.clone()).collect();
    let table = ObjectName::new("temp");
    let topic = TopicName::new("acme.temp");
    let kafka = KafkaConnect::new("localhost:9092", None, None, None, None);
    let select_sql = "SELECT 1";

    let mut group = c.benchmark_group("render_sql");
    group.sample_size(40);

    group.bench_function("source_stream_table", |b| {
        b.iter(|| {
            let stmt = render_source_stream_table(
                black_box(&table),
                black_box(&topic),
                black_box(&kafka),
                None,
            );
            black_box(stmt.sql().len())
        });
    });

    group.bench_function("stream_workflow_mv", |b| {
        b.iter(|| {
            let stmt = render_stream_workflow_mv(black_box(&table), black_box(select_sql));
            black_box(stmt.sql().len())
        });
    });

    for n in [1usize, 64, 256] {
        let rows = insert_rows(n);
        group.bench_with_input(BenchmarkId::new("insert", n), &rows, |b, rows| {
            b.iter(|| {
                let stmt = render_insert(
                    SchemaName::Staging,
                    black_box(&table),
                    black_box(&names),
                    black_box(rows),
                );
                black_box(stmt.sql().len())
            });
        });
    }

    group.finish();
}

criterion_group!(benches, bench_render);
criterion_main!(benches);
