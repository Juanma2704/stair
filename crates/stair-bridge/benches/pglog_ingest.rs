// SPDX-License-Identifier: Apache-2.0
//! Change log ingest bench on PgLog (see `benches/README.md`).
//!
//! Append and read throughput of the Postgres change log (`PgLog`, the dev stack's log), with a
//! plain Postgres `INSERT` of the same bytes as the floor:
//! - `pglog_append/inline_200B/{1,100,1000}`: records per append call, 200-byte values (about
//!   one Nexmark bid as JSON) stored inline in Postgres.
//! - `pglog_append/pointer_1KiB/{100,1000}`: payloads go to the object store (`opendal` memory
//!   service here, so S3 latency is NOT in the number; Postgres and framing are).
//! - `pglog_read/inline_200B/10000`: drain 10,000 records from the start of a stream.
//! - `postgres_floor/insert_200B/{1,100,1000}`: one `INSERT … SELECT unnest(…)` per batch into a
//!   two-column table, same client, same database.
//!
//! Structure follows RisingWave's connector ingest benches (`src/connector/benches/
//! nexmark_integration.rs`, `json_vs_plain_parser.rs`): fixed record shape, `Throughput::Elements`
//! per batch size, a plain baseline in the same group set.
//!
//! ```text
//! SERVING_POSTGRES_URL=postgres://postgres:postgres@localhost:5432/postgres \
//!   cargo bench -p stair-bridge --features pglog,test-util --bench pglog_ingest
//! ```

use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use futures::StreamExt;
use opendal::Operator;
use stair_bridge::provision::{OrgRoles, render_meta, render_org_database};
use stair_bridge::{PgConfig, PgLog, PgLogConfig, PgLogFaults, PgProvision, S3Storage};
use stair_log::{
    LogAppend, LogProvision, LogRead, LogRecord, Partition, ReadFrom, StreamId, StreamSpec,
};
use tokio_postgres::Client;

const SPEC: StreamSpec = StreamSpec {
    partitions: NonZeroU32::MIN,
    max_record_bytes: NonZeroU32::MIN,
};

fn url() -> String {
    std::env::var("SERVING_POSTGRES_URL").expect("blocked: SERVING_POSTGRES_URL is not set")
}

async fn client(url: &str, database: Option<&str>) -> Client {
    let mut config: tokio_postgres::Config = url.parse().expect("url");
    if let Some(database) = database {
        config.dbname(database);
    }
    let (client, connection) = config
        .connect(tokio_postgres::NoTls)
        .await
        .expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

struct Org {
    cfg: PgConfig,
    db: Client,
    memory: Operator,
}

async fn fresh_org() -> Org {
    let url = url();
    let admin = client(&url, None).await;
    let database = format!("pglogbench_{}", std::process::id());
    let owner: String = admin
        .query_one("SELECT current_user::text", &[])
        .await
        .expect("owner")
        .get(0);
    let roles = OrgRoles {
        owner,
        writer: format!("{database}_writer"),
        table_api: format!("{database}_api"),
    };
    let _ = admin
        .batch_execute(&format!(
            "DROP DATABASE IF EXISTS \"{database}\" WITH (FORCE)"
        ))
        .await;
    let _ = admin
        .batch_execute(&format!(
            "DROP ROLE IF EXISTS \"{}\"; DROP ROLE IF EXISTS \"{}\"",
            roles.writer, roles.table_api
        ))
        .await;
    admin
        .batch_execute(render_org_database(&database).expect("ddl").sql())
        .await
        .expect("create database");
    admin
        .batch_execute(&format!(
            "CREATE ROLE \"{}\" LOGIN; CREATE ROLE \"{}\" LOGIN",
            roles.writer, roles.table_api
        ))
        .await
        .expect("roles");
    let db = client(&url, Some(&database)).await;
    for statement in render_meta(&roles).expect("meta") {
        db.batch_execute(statement.sql()).await.expect("meta DDL");
    }
    db.batch_execute("CREATE TABLE public.floor (k bytea, v bytea)")
        .await
        .expect("floor");
    let mut cfg = PgConfig::from_url(&url).expect("url");
    cfg.database = database;
    Org {
        cfg,
        db,
        memory: Operator::new(opendal::services::Memory::default()).expect("memory"),
    }
}

impl Org {
    async fn log(&self, inline_max_bytes: u32) -> Arc<PgLog> {
        let config = PgLogConfig {
            database: self.cfg.clone(),
            bucket: "bucket".to_owned(),
            prefix: "log".to_owned(),
            objects: S3Storage {
                region: None,
                endpoint: None,
                path_style: false,
                credentials: None,
            },
            inline_max_bytes,
            // Large enough that the inline cap never forces pointers during a run.
            inline_cap_bytes: 1 << 40,
        };
        Arc::new(
            PgLog::connect_with(config, self.memory.clone(), PgLogFaults::default())
                .await
                .expect("connect PgLog"),
        )
    }

    async fn stream(&self, name: &str) -> StreamId {
        let stream = StreamId::new(name.to_owned());
        PgProvision::new(self.cfg.clone())
            .ensure(&stream, &SPEC)
            .await
            .expect("ensure");
        stream
    }
}

fn records(n: usize, bytes: usize) -> Vec<LogRecord> {
    (0..n)
        .map(|i| LogRecord {
            key: Bytes::from(format!("k{}", i % 64)),
            value: Some(Bytes::from(vec![b'x'; bytes])),
        })
        .collect()
}

fn bench_ingest(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime");
    let org = rt.block_on(fresh_org());

    let mut group = c.benchmark_group("pglog_append");
    for (label, inline_max, bytes, sizes) in [
        (
            "inline_200B",
            4096_u32,
            200_usize,
            &[1_usize, 100, 1000][..],
        ),
        ("pointer_1KiB", 0, 1024, &[100, 1000][..]),
    ] {
        let log = rt.block_on(org.log(inline_max));
        for &n in sizes {
            let stream = rt.block_on(org.stream(&format!("append_{label}_{n}")));
            let batch = records(n, bytes);
            group.throughput(Throughput::Elements(n as u64));
            group.bench_function(BenchmarkId::new(label, n), |b| {
                b.iter_custom(|iters| {
                    rt.block_on(async {
                        let started = Instant::now();
                        for _ in 0..iters {
                            for result in log.append(&stream, &batch).await {
                                result.expect("append");
                            }
                        }
                        started.elapsed()
                    })
                });
            });
        }
    }
    group.finish();

    let mut group = c.benchmark_group("pglog_read");
    let log = rt.block_on(org.log(4096));
    let stream = rt.block_on(org.stream("read_inline"));
    rt.block_on(async {
        for _ in 0..10 {
            for result in log.append(&stream, &records(1000, 200)).await {
                result.expect("seed");
            }
        }
    });
    group.throughput(Throughput::Elements(10_000));
    group.bench_function(BenchmarkId::new("inline_200B", 10_000), |b| {
        b.iter_custom(|iters| {
            rt.block_on(async {
                let started = Instant::now();
                for _ in 0..iters {
                    let mut read = log
                        .read(&stream, Partition::new(0), ReadFrom::Start)
                        .await
                        .expect("read");
                    let mut seen = 0;
                    while seen < 10_000 {
                        match tokio::time::timeout(Duration::from_secs(10), read.next()).await {
                            Ok(Some(item)) => {
                                item.expect("record");
                                seen += 1;
                            }
                            _ => panic!("read ended at {seen}"),
                        }
                    }
                }
                started.elapsed()
            })
        });
    });
    group.finish();

    let mut group = c.benchmark_group("postgres_floor");
    let insert = rt
        .block_on(
            org.db.prepare(
                "INSERT INTO public.floor SELECT unnest($1::bytea[]), unnest($2::bytea[])",
            ),
        )
        .expect("prepare");
    for n in [1_usize, 100, 1000] {
        let keys: Vec<Vec<u8>> = (0..n)
            .map(|i| format!("k{}", i % 64).into_bytes())
            .collect();
        let values: Vec<Vec<u8>> = (0..n).map(|_| vec![b'x'; 200]).collect();
        group.throughput(Throughput::Elements(n as u64));
        group.bench_function(BenchmarkId::new("insert_200B", n), |b| {
            b.iter_custom(|iters| {
                rt.block_on(async {
                    let started = Instant::now();
                    for _ in 0..iters {
                        org.db
                            .execute(&insert, &[&keys, &values])
                            .await
                            .expect("insert");
                    }
                    started.elapsed()
                })
            });
        });
    }
    group.finish();
}

fn config() -> Criterion {
    Criterion::default()
        .sample_size(30)
        .warm_up_time(Duration::from_secs(2))
        .measurement_time(Duration::from_secs(8))
}

criterion_group! {
    name = benches;
    config = config();
    targets = bench_ingest
}
criterion_main!(benches);
