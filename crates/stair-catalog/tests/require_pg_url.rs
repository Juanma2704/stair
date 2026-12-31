// SPDX-License-Identifier: Apache-2.0
//! Meta-test (AV31): `require_pg_url()` fails loudly when the URL is unset.
//! One test in this binary, so removing the variable races nothing.

#[path = "support/pg.rs"]
mod pg;

#[test]
fn require_pg_url_panics_when_unset() {
    // SAFETY: this binary holds one test; no other thread reads the environment.
    unsafe { std::env::remove_var(pg::PG_URL_ENV) };

    let outcome = std::panic::catch_unwind(pg::require_pg_url);

    assert!(outcome.is_err(), "unset URL must panic, not skip");
}
