// SPDX-License-Identifier: Apache-2.0
//! The Lake key index SQL (P12.37 PD13, PD14). Every key, path and position is a bound
//! parameter. This module never parses a key, reads Iceberg or plans.

use tokio_postgres::types::ToSql;

use crate::write::{
    CommitError, KEY_INDEX_CONFLICT, KeyEntry, KeyIndexWrite, Progress, WriteError,
};

use super::error::{config, from_driver};
use super::progress::{UpdateError, update_progress};
use super::session::PgSession;

/// SQLSTATE of a unique violation: two keys claim one `(file, pos)`.
const UNIQUE_VIOLATION: &str = "23505";
/// SQLSTATE of a foreign key violation: a dropped file still has entries.
const FOREIGN_KEY_VIOLATION: &str = "23503";

const HEAD: &str = "SELECT snapshot_id FROM stair_meta.lake_key_head WHERE table_id = $1";

const LOOKUP: &str = "\
SELECT i.key, f.path, i.pos \
FROM stair_meta.lake_key_index i \
JOIN stair_meta.lake_key_file f ON f.table_id = i.table_id AND f.file_id = i.file_id \
WHERE i.table_id = $1 AND i.key = ANY($2)";

/// The order the foreign key from `lake_key_index` to `lake_key_file` allows.
const RESET: [&str; 3] = [
    "DELETE FROM stair_meta.lake_key_index WHERE table_id = $1",
    "DELETE FROM stair_meta.lake_key_head WHERE table_id = $1",
    "DELETE FROM stair_meta.lake_key_file WHERE table_id = $1",
];

const CLEAR_ROWS: &str = "\
DELETE FROM stair_meta.lake_key_index i \
USING stair_meta.lake_key_file f, unnest($2::text[], $3::bigint[]) AS t(path, pos) \
WHERE i.table_id = $1 AND f.table_id = i.table_id AND f.file_id = i.file_id \
  AND f.path = t.path AND i.pos = t.pos";

const CLEAR_KEYS: &str =
    "DELETE FROM stair_meta.lake_key_index WHERE table_id = $1 AND key = ANY($2)";

const INTERN: &str = "\
INSERT INTO stair_meta.lake_key_file (table_id, path) \
SELECT $1, p FROM unnest($2::text[]) AS p ON CONFLICT (table_id, path) DO NOTHING";

const FILE_IDS: &str =
    "SELECT path, file_id FROM stair_meta.lake_key_file WHERE table_id = $1 AND path = ANY($2)";

const SET: &str = "\
INSERT INTO stair_meta.lake_key_index (table_id, key, file_id, pos) \
SELECT $1, t.k, t.f, t.p FROM unnest($2::bytea[], $3::bigint[], $4::bigint[]) AS t(k, f, p) \
ON CONFLICT (table_id, key) DO UPDATE SET file_id = EXCLUDED.file_id, pos = EXCLUDED.pos";

const DROP_FILES: &str =
    "DELETE FROM stair_meta.lake_key_file WHERE table_id = $1 AND path = ANY($2)";

const STAMP: &str = "\
INSERT INTO stair_meta.lake_key_head (table_id, snapshot_id) VALUES ($1, $2) \
ON CONFLICT (table_id) DO UPDATE SET snapshot_id = EXCLUDED.snapshot_id";

pub(super) async fn head(
    session: &mut PgSession,
    table: [u8; 16],
) -> Result<Option<i64>, WriteError> {
    let table_id: &[u8] = &table;
    let rows = session
        .client()?
        .query(HEAD, &[&table_id])
        .await
        .map_err(from_driver)?;
    rows.first()
        .map(|row| row.try_get(0).map_err(|_| config()))
        .transpose()
}

pub(super) async fn lookup(
    session: &mut PgSession,
    table: [u8; 16],
    keys: &[&[u8]],
) -> Result<Vec<KeyEntry>, WriteError> {
    let table_id: &[u8] = &table;
    let keys: Vec<&[u8]> = keys.to_vec();
    let rows = session
        .client()?
        .query(LOOKUP, &[&table_id, &keys])
        .await
        .map_err(from_driver)?;
    rows.iter()
        .map(|row| {
            Ok(KeyEntry {
                key: row.try_get(0).map_err(|_| config())?,
                file: row.try_get(1).map_err(|_| config())?,
                pos: row.try_get(2).map_err(|_| config())?,
            })
        })
        .collect()
}

/// A unique or foreign-key violation is a conflict no restart fixes, whatever the driver's
/// own retry hint says.
fn conflict_or_classified(err: WriteError) -> CommitError {
    if matches!(err.sqlstate(), UNIQUE_VIOLATION | FOREIGN_KEY_VIOLATION) {
        return CommitError::Permanent {
            table: None,
            sqlstate: err.sqlstate().to_owned(),
            redacted_message: KEY_INDEX_CONFLICT,
        };
    }
    err.into()
}

/// The progress fence, then the steps of `write`, inside the caller's transaction.
pub(super) async fn write(
    session: &mut PgSession,
    progress: &Progress,
    write: &KeyIndexWrite<'_>,
) -> Result<(), CommitError> {
    match update_progress(session, progress).await {
        Ok(()) => {}
        Err(UpdateError::Fenced) => return Err(CommitError::Fenced),
        Err(UpdateError::Driver(err)) => return Err(err.into()),
    }
    steps(session, write).await.map_err(conflict_or_classified)
}

async fn steps(session: &mut PgSession, write: &KeyIndexWrite<'_>) -> Result<(), WriteError> {
    let client = session.client()?;
    let table_id: &[u8] = &write.table;
    if write.reset {
        for sql in RESET {
            client
                .execute(sql, &[&table_id])
                .await
                .map_err(from_driver)?;
        }
    }
    if !write.clear_rows.is_empty() {
        let paths: Vec<&str> = write.clear_rows.iter().map(|(path, _)| *path).collect();
        let positions: Vec<i64> = write.clear_rows.iter().map(|(_, pos)| *pos).collect();
        client
            .execute(CLEAR_ROWS, &[&table_id, &paths, &positions])
            .await
            .map_err(from_driver)?;
    }
    if !write.clear_keys.is_empty() {
        let keys: Vec<&[u8]> = write.clear_keys.to_vec();
        client
            .execute(CLEAR_KEYS, &[&table_id, &keys])
            .await
            .map_err(from_driver)?;
    }
    if !write.set.is_empty() {
        set_entries(client, table_id, write.set).await?;
    }
    if !write.drop_files.is_empty() {
        let paths: Vec<&str> = write.drop_files.to_vec();
        client
            .execute(DROP_FILES, &[&table_id, &paths])
            .await
            .map_err(from_driver)?;
    }
    if let Some(snapshot_id) = write.snapshot_id {
        client
            .execute(STAMP, &[&table_id, &snapshot_id])
            .await
            .map_err(from_driver)?;
    }
    Ok(())
}

/// Interns the paths, resolves their ids, then inserts or moves each key.
async fn set_entries(
    client: &tokio_postgres::Client,
    table_id: &[u8],
    entries: &[KeyEntry],
) -> Result<(), WriteError> {
    let mut paths: Vec<&str> = entries.iter().map(|entry| entry.file.as_str()).collect();
    paths.sort_unstable();
    paths.dedup();
    client
        .execute(INTERN, &[&table_id, &paths])
        .await
        .map_err(from_driver)?;
    let ids: std::collections::HashMap<String, i64> = client
        .query(FILE_IDS, &[&table_id, &paths])
        .await
        .map_err(from_driver)?
        .iter()
        .map(|row| {
            Ok((
                row.try_get(0).map_err(|_| config())?,
                row.try_get(1).map_err(|_| config())?,
            ))
        })
        .collect::<Result<_, WriteError>>()?;
    let keys: Vec<&[u8]> = entries.iter().map(|entry| entry.key.as_slice()).collect();
    let files = entries
        .iter()
        .map(|entry| ids.get(&entry.file).copied().ok_or_else(config))
        .collect::<Result<Vec<i64>, _>>()?;
    let positions: Vec<i64> = entries.iter().map(|entry| entry.pos).collect();
    let params: [&(dyn ToSql + Sync); 4] = [&table_id, &keys, &files, &positions];
    client.execute(SET, &params).await.map_err(from_driver)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_statement_binds_its_values_and_names_no_literal() {
        for sql in [
            HEAD, LOOKUP, CLEAR_ROWS, CLEAR_KEYS, INTERN, FILE_IDS, SET, DROP_FILES, STAMP,
        ]
        .into_iter()
        .chain(RESET)
        {
            assert!(sql.contains("$1"), "{sql}");
            assert!(!sql.contains('\''), "a literal in {sql}");
        }
    }
}
