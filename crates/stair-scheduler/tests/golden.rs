// SPDX-License-Identifier: Apache-2.0
//! Full-render golden (H-5): pin the whole [`Plan`], not a hash triple.

mod common;

use common::{format_plan, golden_input};
use stair_scheduler::{RenderInput, inputs_digest, render};

const GOLDEN: &str = include_str!("fixtures/golden.txt");

#[test]
fn full_render_matches_checked_in_fixture() {
    let (specs, inv) = golden_input();
    let plan = render(&RenderInput { specs: &specs }, &inv);
    let got = format_plan(&plan);
    assert_eq!(got, GOLDEN, "update tests/fixtures/golden.txt to:\n{got}");
}

#[test]
fn golden_digest_matches_inputs_digest() {
    let (specs, inv) = golden_input();
    let plan = render(&RenderInput { specs: &specs }, &inv);
    assert_eq!(
        plan.inputs_digest(),
        inputs_digest(&RenderInput { specs: &specs }, &inv)
    );
}
