// SPDX-License-Identifier: Apache-2.0
//! TPC-H on stair's batch engine configuration (see `benches/README.md`).
//!
//! Runs the 22 TPC-H queries over Parquet with the workspace's DataFusion (54.1, the features
//! `stair-batch` builds with) in two configurations:
//! - `stair`: what a worker's Batch task gets (`stair-batch` `session_context`): 4 target
//!   partitions, one greedy pool of `STAIR_BATCH_MEM_BYTES` (worker default 512 MiB) and the
//!   disk manager disabled, so an over-budget operator fails instead of spilling.
//! - `unbounded`: the same engine with DataFusion's default runtime (no pool, spill allowed).
//!
//! Modeled on RisingWave's published TPC-H setups and DataFusion's own `benchmarks/tpch`: one
//! cold run then `RUNS` timed runs per query, median reported. Output is one JSON line per run.
//!
//! ```text
//! python3 benches/tpch/gen.py 1 /tmp/tpch-sf1
//! cargo bench -p stair-batch --bench tpch_datafusion -- /tmp/tpch-sf1/parquet benches/tpch/queries 3
//! ```

use std::sync::Arc;
use std::time::Instant;

use datafusion::execution::SessionStateBuilder;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};

const TABLES: [&str; 8] = [
    "customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier",
];

fn context(config_name: &str) -> SessionContext {
    let config = SessionConfig::new().with_target_partitions(4);
    let mut builder = SessionStateBuilder::new()
        .with_config(config)
        .with_default_features();
    if config_name == "stair" {
        let limit = std::env::var("STAIR_BATCH_MEM_BYTES")
            .ok()
            .and_then(|raw| raw.parse().ok())
            .unwrap_or(512 * 1024 * 1024);
        let env = RuntimeEnvBuilder::new()
            .with_memory_limit(limit, 1.0)
            .with_disk_manager_builder(
                DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
            )
            .build()
            .expect("runtime");
        builder = builder.with_runtime_env(Arc::new(env));
    }
    SessionContext::new_with_state(builder.build())
}

async fn run_query(ctx: &SessionContext, sql: &str) -> Result<usize, String> {
    let mut rows = 0;
    for statement in sql.split(';').map(str::trim).filter(|s| !s.is_empty()) {
        let df = ctx.sql(statement).await.map_err(|e| e.to_string())?;
        let batches = df.collect().await.map_err(|e| e.to_string())?;
        rows = batches.iter().map(|b| b.num_rows()).sum();
    }
    Ok(rows)
}

fn main() {
    let args: Vec<String> = std::env::args().filter(|a| a != "--bench").collect();
    let (data, queries, runs) = (
        args.get(1).expect("data dir").clone(),
        args.get(2).expect("queries dir").clone(),
        args.get(3)
            .map(|r| r.parse().expect("runs"))
            .unwrap_or(5usize),
    );
    let only = std::env::var("TPCH_CONFIGS").unwrap_or_else(|_| "stair,unbounded".to_owned());
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("runtime");
    rt.block_on(async {
        for config_name in only.split(',') {
            for q in 1..=22 {
                let sql = std::fs::read_to_string(format!("{queries}/q{q}.sql")).expect("query");
                // A fresh context per query, like one Batch run per workflow table.
                let ctx = context(config_name);
                for table in TABLES {
                    ctx.register_parquet(
                        table,
                        &format!("{data}/{table}.parquet"),
                        ParquetReadOptions::default(),
                    )
                    .await
                    .expect("register");
                }
                for run in 0..=runs {
                    let started = Instant::now();
                    let result = run_query(&ctx, &sql).await;
                    let ms = started.elapsed().as_secs_f64() * 1000.0;
                    let (ok, rows, error) = match result {
                        Ok(rows) => (true, rows, String::new()),
                        Err(e) => (false, 0, e.replace('"', "'").chars().take(200).collect()),
                    };
                    println!(
                        "{{\"engine\":\"datafusion-54.1\",\"config\":\"{config_name}\",\"query\":{q},\"run\":{run},\"cold\":{},\"ok\":{ok},\"rows\":{rows},\"ms\":{ms:.3},\"error\":\"{error}\"}}",
                        run == 0
                    );
                    if !ok {
                        break;
                    }
                }
            }
        }
    });
}
