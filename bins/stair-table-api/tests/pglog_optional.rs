// SPDX-License-Identifier: Apache-2.0
//! `STAIR_PGLOG_*` is required only when the Table API has a Lake engine (A3-D4).

use stair_bridge::SecretSource;
use stair_table_api::logs::check_pglog_env;

/// The two settings the check requires; the others are optional.
fn unset_pglog_env() {
    for key in ["STAIR_PGLOG_BUCKET", "STAIR_PGLOG_PREFIX"] {
        // SAFETY: this test binary only ever removes these two variables, never sets them.
        unsafe { std::env::remove_var(key) };
    }
}

#[test]
fn pglog_optional_lake_off_starts_without_the_variables() {
    unset_pglog_env();

    check_pglog_env(&SecretSource::from_env(), false).expect("no Lake engine, no PgLog setting");
}

#[test]
fn pglog_optional_lake_on_names_the_missing_variable() {
    unset_pglog_env();

    let error = check_pglog_env(&SecretSource::from_env(), true).expect_err("no bucket");

    assert!(error.to_string().contains("STAIR_PGLOG_BUCKET"), "{error}");
}
