// SPDX-License-Identifier: Apache-2.0
//! `Mem`: a second in-memory database beside the catalog's (PD5).

use std::str::FromStr;

use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};

use super::{UsageError, UsagePool, database_error};

/// One connection, never recycled: recycling it would wipe the database.
pub(super) fn open() -> Result<UsagePool, UsageError> {
    let options = SqliteConnectOptions::from_str("sqlite::memory:").map_err(database_error)?;
    Ok(UsagePool::Sqlite(
        SqlitePoolOptions::new()
            .max_connections(1)
            .test_before_acquire(false)
            .idle_timeout(None)
            .max_lifetime(None)
            .connect_lazy_with(options),
    ))
}
