// SPDX-License-Identifier: Apache-2.0
//! One-shot decrypt tool. No runtime, tracing, or config file (D8).

use std::io;
use std::process::exit;

use stair_bridge::SecretSource;
use stair_decrypt::run;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let code = run(
        &args,
        io::stdin().lock(),
        io::stdout().lock(),
        io::stderr().lock(),
        SecretSource::from_env(),
    );
    exit(code);
}
