// SPDX-License-Identifier: Apache-2.0
//! Postgres: schema `usage` in the catalog database, its own pool of two (PD5).

use std::str::FromStr;

use sqlx::postgres::{PgConnectOptions, PgPoolOptions};

use super::{UsageError, UsagePool, database_error};
use crate::CatalogUrl;
use crate::postgres::IDLE_IN_TRANSACTION_LIMIT;

pub(super) const CREATE_SCHEMA: &str = "CREATE SCHEMA IF NOT EXISTS usage";
pub(super) const BEGIN_WRITE: &str = "BEGIN ISOLATION LEVEL READ COMMITTED";
/// Holds the fence row until commit, so a newer generation waits for this write.
pub(super) const SHARE_FENCE: &str = "SELECT epoch FROM usage_fence WHERE id = 1 FOR SHARE";
pub(super) const LOCK_PERIODS: &str = "LOCK TABLE usage_periods IN SHARE MODE";

pub(super) fn open(catalog: &CatalogUrl) -> Result<UsagePool, UsageError> {
    let mut options = PgConnectOptions::from_str(catalog.dsn())
        .map_err(database_error)?
        .options([("search_path", "usage"), IDLE_IN_TRANSACTION_LIMIT]);
    if let Some(secret) = catalog.password() {
        options = options.password(secret.expose());
    }
    Ok(UsagePool::Postgres(
        PgPoolOptions::new()
            .max_connections(2)
            .connect_lazy_with(options),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn p1311_usage_pool_ends_a_silent_transaction() {
        let url = CatalogUrl::parse("postgres://u@db.example/catalog").expect("url");
        let Ok(UsagePool::Postgres(pool)) = open(&url) else {
            panic!("a lazy postgres pool");
        };
        let options = pool.connect_options();
        assert_eq!(
            options.get_options(),
            Some("-c search_path=usage -c idle_in_transaction_session_timeout=10s")
        );
    }
}
