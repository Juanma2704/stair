// SPDX-License-Identifier: Apache-2.0
//! Entrypoint: env → `stair-rt` shell. Logic lives in the lib for in-process tests.

use std::process::exit;

use stair_controller::{Config, rekey, run};

const EXIT_CONFIG: i32 = 2;
const EXIT_BOOT: i32 = 1;

fn main() -> ! {
    let _ = dotenvy::dotenv();
    stair_rt::init_tracing();

    let config = match Config::from_env() {
        Ok(config) => config,
        Err(err) => {
            tracing::error!(
                error = &err as &dyn std::error::Error,
                "invalid controller configuration",
            );
            exit(EXIT_CONFIG);
        }
    };

    // `stair-controller rekey` rotates every org login role and starts no server (P12.44 PD9).
    if std::env::args().nth(1).as_deref() == Some("rekey") {
        stair_rt::run_process(move |_shutdown| async move {
            if let Err(err) = rekey(config).await {
                tracing::error!(error = &err as &dyn std::error::Error, "rekey failed");
                exit(EXIT_BOOT);
            }
        })
    }

    stair_rt::run_process(move |shutdown| async move {
        if let Err(err) = run(config, shutdown).await {
            tracing::error!(
                error = &err as &dyn std::error::Error,
                "controller failed to boot",
            );
            exit(EXIT_BOOT);
        }
    })
}
