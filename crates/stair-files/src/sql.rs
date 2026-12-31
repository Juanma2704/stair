// SPDX-License-Identifier: Apache-2.0
//! Every statement the service runs, and the parse of every cell it reads back.
//!
//! The session reads text cells only, so each `SELECT` casts every column to text. Client text
//! appears only as a bind, never in the SQL text.

use stair_bridge::table_sql::{Param, Statement};
use uuid::Uuid;

use crate::error::FileError;
use crate::model::{FileRow, IssueUpload, UploadState};

/// Fixed key of the per-org issue lock (PD7). Each org has its own database, so it is per org.
const FILES_ISSUE_LOCK: i64 = 0x4649_4c45_5f49_5353;

const RFC3339: &str = "'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"'";

fn text(value: impl Into<String>) -> Param {
    Param::Text(Some(value.into()))
}

/// Ids are stored as hyphenated lowercase text (the served types have no uuid).
fn uuid_text(id: Uuid) -> Param {
    text(id.hyphenated().to_string())
}

fn stmt(sql: impl Into<String>, params: Vec<Param>) -> Statement {
    Statement::rendered(sql.into(), params)
}

/// `size` of a file is 5 GiB at most, so it fits `i64`.
fn big(value: u64) -> Param {
    Param::BigInt(i64::try_from(value).unwrap_or(i64::MAX))
}

/// A file row as the service reads it, with its stored key (never returned to a caller).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StoredFile {
    pub row: FileRow,
    pub key: Option<String>,
}

/// An upload row as register reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UploadRow {
    pub key: String,
    pub size: u64,
    pub state: UploadState,
    pub path: String,
    pub sha256: String,
    pub content_type: String,
    /// `register_by <= now()` in the reading transaction.
    pub expired: bool,
}

pub(crate) fn issue_lock() -> Statement {
    stmt(
        "SELECT pg_advisory_xact_lock($1)",
        vec![Param::BigInt(FILES_ISSUE_LOCK)],
    )
}

pub(crate) fn count_pending() -> Statement {
    stmt(
        "SELECT count(*)::text FROM stair_files.uploads \
         WHERE state = 'pending' AND register_by > now()",
        Vec::new(),
    )
}

pub(crate) fn insert_upload(
    id: Uuid,
    upload: &IssueUpload,
    key: &str,
    window_secs: u64,
) -> Statement {
    stmt(
        "INSERT INTO stair_files.uploads \
         (id, path, key, size, sha256, content_type, state, register_by) \
         VALUES ($1, $2, $3, $4, $5, $6, 'pending', now() + $7::bigint * interval '1 second')",
        vec![
            uuid_text(id),
            text(&upload.path),
            text(key),
            big(upload.size),
            text(&upload.sha256),
            text(&upload.content_type),
            big(window_secs),
        ],
    )
}

fn select_upload(id: Uuid, suffix: &str) -> Statement {
    stmt(
        format!(
            "SELECT key, size::text, state, (register_by <= now())::text, path, sha256, content_type \
             FROM stair_files.uploads WHERE id = $1{suffix}"
        ),
        vec![uuid_text(id)],
    )
}

pub(crate) fn read_upload(id: Uuid) -> Statement {
    select_upload(id, "")
}

pub(crate) fn lock_upload(id: Uuid) -> Statement {
    select_upload(id, " FOR UPDATE")
}

pub(crate) fn set_upload_state(id: Uuid, state: UploadState) -> Statement {
    stmt(
        "UPDATE stair_files.uploads SET state = $2 WHERE id = $1 AND state = 'pending'",
        vec![uuid_text(id), text(state.as_str())],
    )
}

fn file_columns() -> String {
    format!(
        "path, version, key, size::text, sha256, content_type, is_delete_marker::text, \
         to_char(created_at AT TIME ZONE 'UTC', {RFC3339}), \
         to_char(archived_at AT TIME ZONE 'UTC', {RFC3339})"
    )
}

fn select_file(condition: &str, params: Vec<Param>, suffix: &str) -> Statement {
    stmt(
        format!(
            "SELECT {} FROM stair_files.files WHERE {condition}{suffix}",
            file_columns()
        ),
        params,
    )
}

pub(crate) fn file_by_version(version: Uuid) -> Statement {
    select_file("version = $1", vec![uuid_text(version)], "")
}

/// The current row of `path`, locked. It may be a tombstone.
pub(crate) fn lock_current(path: &str) -> Statement {
    select_file(
        "path = $1 AND archived_at IS NULL",
        vec![text(path)],
        " FOR UPDATE",
    )
}

pub(crate) fn current_live(path: &str) -> Statement {
    select_file(
        "path = $1 AND archived_at IS NULL AND NOT is_delete_marker",
        vec![text(path)],
        "",
    )
}

pub(crate) fn live_version(path: &str, version: Uuid) -> Statement {
    select_file(
        "path = $1 AND version = $2 AND NOT is_delete_marker",
        vec![text(path), uuid_text(version)],
        "",
    )
}

pub(crate) fn archive(version: Uuid) -> Statement {
    stmt(
        "UPDATE stair_files.files SET archived_at = now() \
         WHERE version = $1 AND archived_at IS NULL",
        vec![uuid_text(version)],
    )
}

pub(crate) fn insert_file(
    path: &str,
    version: Uuid,
    key: &str,
    size: u64,
    sha256: &str,
    content_type: &str,
) -> Statement {
    stmt(
        "INSERT INTO stair_files.files \
         (path, version, key, size, sha256, content_type, is_delete_marker) \
         VALUES ($1, $2, $3, $4, $5, $6, false)",
        vec![
            text(path),
            uuid_text(version),
            text(key),
            big(size),
            text(sha256),
            text(content_type),
        ],
    )
}

pub(crate) fn insert_tombstone(path: &str, version: Uuid) -> Statement {
    stmt(
        "INSERT INTO stair_files.files (path, version, is_delete_marker) VALUES ($1, $2, true)",
        vec![text(path), uuid_text(version)],
    )
}

/// One listing probe on the partial index `files_live`: the first live path past `bound`.
/// `op` and `dir` come from the bound table, never from a client.
pub(crate) fn list_probe(bound: Option<(&'static str, &str)>, descending: bool) -> Statement {
    let (clause, params) = match bound {
        Some((op, value)) => (format!(" AND path {op} $1"), vec![text(value)]),
        None => (String::new(), Vec::new()),
    };
    let dir = if descending { "DESC" } else { "ASC" };
    stmt(
        format!(
            "SELECT {} FROM stair_files.files \
             WHERE archived_at IS NULL AND NOT is_delete_marker{clause} \
             ORDER BY path {dir} LIMIT 1",
            file_columns()
        ),
        params,
    )
}

fn corrupt(what: &'static str) -> FileError {
    tracing::error!(what, "a file table cell does not parse");
    FileError::Db(stair_bridge::WriteError::refused(what))
}

type Cells = Vec<Option<String>>;

fn cell(cells: &Cells, index: usize, what: &'static str) -> Result<String, FileError> {
    cells
        .get(index)
        .and_then(Clone::clone)
        .ok_or_else(|| corrupt(what))
}

fn optional(cells: &Cells, index: usize) -> Option<String> {
    cells.get(index).and_then(Clone::clone)
}

fn flag(text: &str, what: &'static str) -> Result<bool, FileError> {
    match text {
        "t" | "true" => Ok(true),
        "f" | "false" => Ok(false),
        _ => Err(corrupt(what)),
    }
}

pub(crate) fn parse_file(cells: &Cells) -> Result<StoredFile, FileError> {
    let size = optional(cells, 3)
        .map(|size| size.parse::<u64>().map_err(|_| corrupt("size")))
        .transpose()?;
    Ok(StoredFile {
        row: FileRow {
            path: cell(cells, 0, "path")?,
            version: cell(cells, 1, "version")?
                .parse()
                .map_err(|_| corrupt("version"))?,
            size,
            sha256: optional(cells, 4),
            content_type: optional(cells, 5),
            is_delete_marker: flag(&cell(cells, 6, "is_delete_marker")?, "is_delete_marker")?,
            created_at: cell(cells, 7, "created_at")?,
            archived_at: optional(cells, 8),
        },
        key: optional(cells, 2),
    })
}

pub(crate) fn parse_upload(cells: &Cells) -> Result<UploadRow, FileError> {
    let state = cell(cells, 2, "state")?;
    Ok(UploadRow {
        key: cell(cells, 0, "key")?,
        size: cell(cells, 1, "size")?
            .parse()
            .map_err(|_| corrupt("size"))?,
        state: UploadState::parse(&state).ok_or_else(|| corrupt("state"))?,
        expired: flag(&cell(cells, 3, "expired")?, "expired")?,
        path: cell(cells, 4, "path")?,
        sha256: cell(cells, 5, "sha256")?,
        content_type: cell(cells, 6, "content_type")?,
    })
}

pub(crate) fn parse_count(cells: &Cells) -> Result<u64, FileError> {
    cell(cells, 0, "count")?
        .parse()
        .map_err(|_| corrupt("count"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cells(values: &[Option<&str>]) -> Cells {
        values.iter().map(|v| v.map(str::to_owned)).collect()
    }

    #[test]
    fn a_file_row_parses_from_text_cells() {
        let version = Uuid::from_u128(7);
        let parsed = parse_file(&cells(&[
            Some("a/b"),
            Some(&version.hyphenated().to_string()),
            Some("orgs/acme/blobs/x"),
            Some("42"),
            Some("ab"),
            Some("text/plain"),
            Some("false"),
            Some("2026-12-06T10:15:00Z"),
            None,
        ]))
        .expect("parses");
        assert_eq!(parsed.row.size, Some(42));
        assert_eq!(parsed.row.version, version);
        assert!(!parsed.row.is_delete_marker);
        assert_eq!(parsed.row.archived_at, None);
        assert_eq!(parsed.key.as_deref(), Some("orgs/acme/blobs/x"));
    }

    #[test]
    fn a_cell_that_does_not_parse_is_a_database_fault() {
        let bad = cells(&[
            Some("a"),
            Some("not-a-uuid"),
            None,
            None,
            None,
            None,
            Some("f"),
            Some("t"),
            None,
        ]);
        assert!(matches!(parse_file(&bad), Err(FileError::Db(_))));
    }

    #[test]
    fn no_client_text_reaches_the_sql_text() {
        let probe = list_probe(Some((">=", "a'; DROP TABLE x; --")), false);
        assert!(!probe.sql().contains("DROP"));
        assert_eq!(probe.param_count(), 1);
    }
}
