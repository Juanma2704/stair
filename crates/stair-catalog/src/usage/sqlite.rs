// SPDX-License-Identifier: Apache-2.0
//! SQLite: `usage.db` in the catalog file's folder, WAL, one writer (PD5).

use std::str::FromStr;

use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions};

use super::{UsageError, UsagePool, database_error};
use crate::CatalogUrl;

/// Takes the write lock at once, so the fence cannot move before the commit.
pub(super) const BEGIN_WRITE: &str = "BEGIN IMMEDIATE";

pub(super) fn open(catalog: &CatalogUrl) -> Result<UsagePool, UsageError> {
    let options = SqliteConnectOptions::from_str(catalog.dsn()).map_err(database_error)?;
    let file = options.get_filename().with_file_name("usage.db");
    let options = options
        .filename(file)
        .journal_mode(SqliteJournalMode::Wal)
        .create_if_missing(true);
    Ok(UsagePool::Sqlite(
        SqlitePoolOptions::new()
            .max_connections(1)
            .connect_lazy_with(options),
    ))
}
