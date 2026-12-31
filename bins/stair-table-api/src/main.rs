// SPDX-License-Identifier: Apache-2.0
//! Entrypoint: env → `stair-rt` shell. Logic lives in the lib for in-process tests.

use std::process::exit;

use stair_table_api::{Config, run};

const EXIT_BOOT: i32 = 1;
const EXIT_CONFIG: i32 = 2;

fn main() -> ! {
    let _ = dotenvy::dotenv();
    stair_rt::init_tracing();

    let config = match Config::from_env() {
        Ok(config) => config,
        Err(err) => {
            tracing::error!(
                error = &err as &dyn std::error::Error,
                "invalid configuration"
            );
            exit(EXIT_CONFIG);
        }
    };

    stair_rt::run_process(move |shutdown| async move {
        if let Err(err) = run(config, shutdown).await {
            tracing::error!(error = &err as &dyn std::error::Error, "table api failed");
            exit(EXIT_BOOT);
        }
    })
}
