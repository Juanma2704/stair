// SPDX-License-Identifier: Apache-2.0
//! Shared PostgreSQL test helper (program Test seams).

/// Env var holding the PostgreSQL URL for `#[ignore]` rows.
pub const PG_URL_ENV: &str = "STAIR_CATALOG_TEST_POSTGRES_URL";

/// The PostgreSQL URL.
///
/// # Panics
///
/// When [`PG_URL_ENV`] is unset, so `--ignored` without a server fails
/// instead of passing silently.
pub fn require_pg_url() -> String {
    std::env::var(PG_URL_ENV)
        .unwrap_or_else(|_| panic!("{PG_URL_ENV} must be set to run this PostgreSQL row"))
}
