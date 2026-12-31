// SPDX-License-Identifier: Apache-2.0
//! Normal-session operations on the org database as the relay role: slot facts, the progress
//! record, rebuild requests, and the table copy.

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use bytes::{BufMut, Bytes, BytesMut};
use futures::future::maybe_done;
use futures::{Stream, StreamExt, poll, stream};
use tokio_postgres::Client;

use super::conn::{OUTPUT_SETTINGS, transient};
use super::pgoutput::{Datum, Tuple};
use super::session::{SystemId, lsn_text, parse_lsn};
use super::{CdcError, identifier};
use crate::postgres::{OPEN_LIMIT, PgConfig};
use crate::retry::{RetryHint, classify_sqlstate};

const SELECT_SLOT: &str = "\
SELECT s.active_pid, coalesce(s.wal_status, ''), coalesce(s.confirmed_flush_lsn::text, '0/0'), \
coalesce((to_jsonb(s) ->> 'conflicting')::boolean, false), \
s.safe_wal_size \
FROM pg_catalog.pg_replication_slots s WHERE s.slot_name = $1";

const END_SESSIONS: &str = "\
SELECT pg_catalog.pg_terminate_backend(active_pid) FROM pg_catalog.pg_replication_slots \
WHERE slot_name = $1 AND active_pid IS NOT NULL";

const SELECT_ORG: &str = "\
SELECT slot_epoch, slot, system_id, timeline, processed_through::text \
FROM stair_meta.cdc_progress";

const SELECT_TABLES: &str = "\
SELECT table_id, generation, relation_oid, boundary, last_lsn::text, last_class, last_ordinal, \
copy_lsn::text, copy_rows FROM stair_meta.cdc_table_progress ORDER BY table_id, generation";

/// One row, so a stale relay (lower epoch) writes nothing.
const UPSERT_ORG: &str = "\
INSERT INTO stair_meta.cdc_progress AS p \
(slot_epoch, slot, system_id, timeline, processed_through) \
VALUES ($1, $2, $3, $4, $5::text::pg_lsn) \
ON CONFLICT (singleton) DO UPDATE SET slot_epoch = EXCLUDED.slot_epoch, slot = EXCLUDED.slot, \
system_id = EXCLUDED.system_id, timeline = EXCLUDED.timeline, \
processed_through = EXCLUDED.processed_through WHERE p.slot_epoch <= EXCLUDED.slot_epoch";

/// A row without a copy keeps the copy columns a copy recorded earlier.
const UPSERT_TABLE: &str = "\
INSERT INTO stair_meta.cdc_table_progress AS t \
(table_id, generation, relation_oid, boundary, last_lsn, last_class, last_ordinal, copy_lsn, \
copy_rows, copied_at) \
VALUES ($1, $2, $3, $4, $5::text::pg_lsn, $6, $7, $8::text::pg_lsn, $9, \
CASE WHEN $9::bigint IS NULL THEN NULL ELSE now() END) \
ON CONFLICT (table_id, generation) DO UPDATE SET relation_oid = EXCLUDED.relation_oid, \
boundary = EXCLUDED.boundary, last_lsn = coalesce(EXCLUDED.last_lsn, t.last_lsn), \
last_class = coalesce(EXCLUDED.last_class, t.last_class), \
last_ordinal = coalesce(EXCLUDED.last_ordinal, t.last_ordinal), \
copy_lsn = coalesce(EXCLUDED.copy_lsn, t.copy_lsn), \
copy_rows = coalesce(EXCLUDED.copy_rows, t.copy_rows), \
copied_at = coalesce(EXCLUDED.copied_at, t.copied_at)";

const INSERT_REQUEST: &str = "\
INSERT INTO stair_meta.cdc_request (reason, tables, detail) VALUES ($1, $2, $3)";

/// The longest server wording a request row keeps.
const DETAIL_MAX_CHARS: usize = 240;

/// A relation to copy. Names are plain identifiers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Relation {
    /// Schema name.
    pub schema: String,
    /// Table name.
    pub table: String,
}

/// What `pg_replication_slots` says about one slot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotHealth {
    /// Pid of the walsender holding the slot.
    pub active_pid: Option<i32>,
    /// `reserved`, `extended`, `unreserved`, `lost`, or empty.
    pub wal_status: String,
    /// The slot's `confirmed_flush_lsn`.
    pub confirmed_flush: u64,
    /// The slot was invalidated by recovery conflict (PostgreSQL 16 and later).
    pub conflicting: bool,
    /// Bytes of WAL the slot may still retain; `None` when no `max_slot_wal_keep_size` is set.
    pub safe_wal_size: Option<i64>,
}

/// The highest source position a table's stream holds, as the log records it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourcePoint {
    /// Source commit LSN.
    pub lsn: u64,
    /// `0` for a copy row, `1` for a change row.
    pub class: u8,
    /// Zero-based ordinal within the class and LSN.
    pub ordinal: u64,
}

/// A finished table copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CopyDone {
    /// The copy's snapshot LSN `C_t`.
    pub lsn: u64,
    /// Rows copied.
    pub rows: u64,
}

/// One `cdc_table_progress` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableProgress {
    /// The table.
    pub table_id: [u8; 16],
    /// Its generation.
    pub generation: u32,
    /// Relation oid at the time of the write.
    pub relation_oid: u32,
    /// Log position after the last record appended for the table.
    pub boundary: Vec<u8>,
    /// The last source position appended; `None` before the first record.
    pub last_source: Option<SourcePoint>,
    /// The copy, once recorded.
    pub copy: Option<CopyDone>,
}

/// The `cdc_progress` row with the table rows. `processed_through` only moves forward.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Progress {
    /// Slot epoch the relay wrote under (D-CDC5).
    pub slot_epoch: u32,
    /// Slot name.
    pub slot: String,
    /// Cluster and timeline the slot was created on.
    pub system: SystemId,
    /// Every transaction whose end LSN is at or below this is in the log.
    pub processed_through: u64,
    /// Table rows: all of them from [`CdcMeta::progress`], the touched ones in a [`Recorded`].
    pub tables: Vec<TableProgress>,
}

/// What [`CdcMeta::record`] writes in one transaction: the org row and the touched table rows.
pub type Recorded = Progress;

/// A rebuild request the controller answers (PD8).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RebuildRequest {
    /// Why, as the relay names it.
    pub reason: String,
    /// The tables to rebuild; empty means the whole org.
    pub tables: Vec<[u8; 16]>,
    /// What the controller cannot see otherwise: the server's wording behind a failed copy.
    pub detail: Option<String>,
}

fn from_driver(err: &tokio_postgres::Error) -> CdcError {
    let code = err.code().map_or("", |state| state.code());
    tracing::debug!(sqlstate = code, "cdc meta statement failed");
    match classify_sqlstate(code) {
        (RetryHint::Retryable, _) => CdcError::Transient,
        (RetryHint::Permanent, reason) => CdcError::Permanent(reason),
    }
}

/// [`from_driver`], first keeping the server's SQLSTATE and message for the request row.
fn copy_failed(sink: &Mutex<Option<String>>, err: &tokio_postgres::Error) -> CdcError {
    let text = err.as_db_error().map_or_else(
        || err.to_string(),
        |db| format!("{} {}", db.code().code(), db.message()),
    );
    if let Ok(mut held) = sink.lock() {
        *held = Some(text.chars().take(DETAIL_MAX_CHARS).collect());
    }
    from_driver(err)
}

fn narrow<T: TryFrom<i64>>(value: i64) -> Result<T, CdcError> {
    T::try_from(value).map_err(|_| CdcError::Permanent("progress: out of range"))
}

fn read_lsn(text: &str) -> Result<u64, CdcError> {
    parse_lsn(text).ok_or(CdcError::Permanent("progress: lsn"))
}

/// A session on the org database as the relay role.
pub struct CdcMeta {
    session: crate::postgres::PgSession,
    /// The newest copy failure's SQLSTATE and message (never the row `DETAIL`), kept for the
    /// request row because [`CdcError`] carries neither.
    copy_error: Arc<Mutex<Option<String>>>,
}

impl CdcMeta {
    /// Open a session; `cfg` names the relay role and the org database.
    ///
    /// # Errors
    ///
    /// `Transient` on a socket failure, `Permanent` on a refused login.
    pub async fn connect(cfg: &PgConfig) -> Result<Self, CdcError> {
        let session = cfg
            .connect_provisioned()
            .await
            .map_err(|err| match err.retry_hint() {
                RetryHint::Retryable => CdcError::Transient,
                RetryHint::Permanent => CdcError::Permanent("connect"),
            })?;
        Ok(Self {
            session,
            copy_error: Arc::default(),
        })
    }

    fn client(&self) -> Result<&Client, CdcError> {
        self.session.client().map_err(transient)
    }

    /// The server's wording of the newest failed [`Self::copy_rows`], `None` when none failed.
    #[must_use]
    pub fn copy_error(&self) -> Option<String> {
        self.copy_error.lock().ok()?.clone()
    }

    /// Ends the transaction a failed [`Self::copy_rows`] left open. Until then the server answers
    /// every statement with `25P02`, so the request row for the failure could not be written.
    pub async fn abandon_copy(&mut self) {
        if let Ok(client) = self.client() {
            let _ = client.batch_execute("ROLLBACK").await;
        }
    }

    /// The slot's health, or `None` when it does not exist.
    ///
    /// # Errors
    ///
    /// As [`Self::connect`].
    pub async fn slot_health(&mut self, slot: &str) -> Result<Option<SlotHealth>, CdcError> {
        let row = self
            .client()?
            .query_opt(SELECT_SLOT, &[&slot])
            .await
            .map_err(|err| from_driver(&err))?;
        row.map(|row| {
            Ok(SlotHealth {
                active_pid: row.get(0),
                wal_status: row.get(1),
                confirmed_flush: read_lsn(row.get(2))?,
                conflicting: row.get(3),
                safe_wal_size: row.get(4),
            })
        })
        .transpose()
    }

    /// Terminate every other session on `slot` (CDC-L4). The caller then waits out the append
    /// deadline.
    ///
    /// # Errors
    ///
    /// As [`Self::connect`].
    pub async fn end_other_sessions(&mut self, slot: &str) -> Result<(), CdcError> {
        self.client()?
            .query(END_SESSIONS, &[&slot])
            .await
            .map(drop)
            .map_err(|err| from_driver(&err))
    }

    /// The progress record, or `None` when the org has none yet (first start).
    ///
    /// # Errors
    ///
    /// As [`Self::connect`], or `Permanent` on a row it cannot read.
    pub async fn progress(&mut self) -> Result<Option<Progress>, CdcError> {
        let client = self.client()?;
        let Some(org) = client
            .query_opt(SELECT_ORG, &[])
            .await
            .map_err(|err| from_driver(&err))?
        else {
            return Ok(None);
        };
        let mut tables = Vec::new();
        for row in client
            .query(SELECT_TABLES, &[])
            .await
            .map_err(|err| from_driver(&err))?
        {
            let last_lsn: Option<&str> = row.get(4);
            let last_source = match last_lsn {
                None => None,
                Some(text) => Some(SourcePoint {
                    lsn: read_lsn(text)?,
                    class: narrow::<u8>(i64::from(row.get::<_, i16>(5)))?,
                    ordinal: narrow(row.get(6))?,
                }),
            };
            let copy_lsn: Option<&str> = row.get(7);
            let copy = match copy_lsn {
                None => None,
                Some(text) => Some(CopyDone {
                    lsn: read_lsn(text)?,
                    rows: narrow(row.get(8))?,
                }),
            };
            tables.push(TableProgress {
                table_id: row
                    .get::<_, Vec<u8>>(0)
                    .try_into()
                    .map_err(|_| CdcError::Permanent("progress: table id"))?,
                generation: narrow(i64::from(row.get::<_, i32>(1)))?,
                relation_oid: row.get(2),
                boundary: row.get(3),
                last_source,
                copy,
            });
        }
        Ok(Some(Progress {
            slot_epoch: narrow(i64::from(org.get::<_, i32>(0)))?,
            slot: org.get(1),
            system: SystemId {
                system_id: org
                    .get::<_, &str>(2)
                    .parse()
                    .map_err(|_| CdcError::Permanent("progress: system id"))?,
                timeline: narrow(org.get(3))?,
            },
            processed_through: read_lsn(org.get(4))?,
            tables,
        }))
    }

    /// Write the org row and every table row in one transaction; returns after commit.
    ///
    /// # Errors
    ///
    /// `Permanent("stale epoch")` when the stored epoch is above `done.slot_epoch`, so a stale
    /// relay cannot overwrite a rebuild.
    pub async fn record(&mut self, done: &Recorded) -> Result<(), CdcError> {
        let client = self.client()?;
        client
            .batch_execute(&format!("BEGIN; {OPEN_LIMIT}"))
            .await
            .map_err(|err| from_driver(&err))?;
        match write_record(client, done).await {
            Ok(()) => client
                .batch_execute("COMMIT")
                .await
                .map_err(|err| from_driver(&err)),
            Err(err) => {
                let _ = client.batch_execute("ROLLBACK").await;
                Err(err)
            }
        }
    }

    /// Ask the controller to rebuild (PD8). The relay fails right after.
    ///
    /// # Errors
    ///
    /// As [`Self::connect`].
    pub async fn request_rebuild(&mut self, req: &RebuildRequest) -> Result<(), CdcError> {
        let tables: Vec<&[u8]> = req.tables.iter().map(<[u8; 16]>::as_slice).collect();
        self.client()?
            .execute(INSERT_REQUEST, &[&req.reason, &tables, &req.detail])
            .await
            .map(drop)
            .map_err(|err| from_driver(&err))
    }

    /// Every row of `relation`'s `columns` at `snapshot`, in text form. The transaction commits
    /// once the server has sent the rows; after a failure the caller drops this session (the copy
    /// is rebuilt).
    ///
    /// # Errors
    ///
    /// `Permanent` for a name that is not a plain identifier or a snapshot name that is not
    /// hexadecimal; the stream yields `Transient` when the connection fails.
    pub async fn copy_rows(
        &mut self,
        snapshot: &str,
        relation: &Relation,
        columns: &[String],
    ) -> Result<impl Stream<Item = Result<Tuple, CdcError>>, CdcError> {
        if snapshot.is_empty() || !snapshot.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-') {
            return Err(CdcError::Permanent("snapshot name"));
        }
        let columns = columns
            .iter()
            .map(|column| identifier(column).map(|name| format!("\"{name}\"")))
            .collect::<Result<Vec<_>, _>>()?
            .join(", ");
        let sink = Arc::clone(&self.copy_error);
        let client = self.client()?;
        let settings = OUTPUT_SETTINGS
            .iter()
            .map(|(name, value)| format!("SET LOCAL {name} = '{value}'"))
            .collect::<Vec<_>>()
            .join("; ");
        client
            .batch_execute(&format!(
                "BEGIN ISOLATION LEVEL REPEATABLE READ; SET TRANSACTION SNAPSHOT '{snapshot}'; {OPEN_LIMIT}; {settings}"
            ))
            .await
            .map_err(|err| copy_failed(&sink, &err))?;
        let copy = client
            .copy_out(&format!(
                "COPY (SELECT {columns} FROM \"{}\".\"{}\") TO STDOUT",
                identifier(&relation.schema)?,
                identifier(&relation.table)?
            ))
            .await
            .map_err(|err| copy_failed(&sink, &err))?;
        // Queued behind the COPY, so a slow reader never leaves the server idle under OPEN_LIMIT.
        let mut commit = maybe_done(Box::pin(client.batch_execute("COMMIT")));
        // The first poll sends it.
        let _ = poll!(&mut commit);
        let state = (Box::pin(copy), BytesMut::new(), VecDeque::new(), commit);
        Ok(stream::try_unfold(
            state,
            move |(mut copy, mut pending, mut ready, mut commit)| {
                let sink = Arc::clone(&sink);
                async move {
                    loop {
                        if let Some(row) = ready.pop_front() {
                            return Ok(Some((row, (copy, pending, ready, commit))));
                        }
                        match copy.next().await {
                            Some(Ok(chunk)) => {
                                pending.put_slice(&chunk);
                                take_rows(&mut pending, &mut ready)?;
                            }
                            Some(Err(err)) => return Err(copy_failed(&sink, &err)),
                            None if pending.is_empty() => {
                                (&mut commit).await;
                                if let Some(Err(err)) = Pin::new(&mut commit).take_output() {
                                    return Err(copy_failed(&sink, &err));
                                }
                                return Ok(None);
                            }
                            None => return Err(CdcError::Permanent("copy: truncated row")),
                        }
                    }
                }
            },
        ))
    }
}

async fn write_record(client: &Client, done: &Recorded) -> Result<(), CdcError> {
    let epoch =
        i32::try_from(done.slot_epoch).map_err(|_| CdcError::Permanent("progress: epoch"))?;
    let timeline = i64::from(done.system.timeline);
    let written = client
        .execute(
            UPSERT_ORG,
            &[
                &epoch,
                &done.slot,
                &done.system.system_id.to_string(),
                &timeline,
                &lsn_text(done.processed_through),
            ],
        )
        .await
        .map_err(|err| from_driver(&err))?;
    if written == 0 {
        return Err(CdcError::Permanent("stale epoch"));
    }
    for table in &done.tables {
        let generation = i32::try_from(table.generation)
            .map_err(|_| CdcError::Permanent("progress: generation"))?;
        let last_lsn = table.last_source.map(|source| lsn_text(source.lsn));
        let last_class = table.last_source.map(|source| i16::from(source.class));
        let last_ordinal = table
            .last_source
            .map(|source| i64::try_from(source.ordinal))
            .transpose();
        let copy_lsn = table.copy.map(|copy| lsn_text(copy.lsn));
        let copy_rows = table.copy.map(|copy| i64::try_from(copy.rows)).transpose();
        let (Ok(last_ordinal), Ok(copy_rows)) = (last_ordinal, copy_rows) else {
            return Err(CdcError::Permanent("progress: out of range"));
        };
        client
            .execute(
                UPSERT_TABLE,
                &[
                    &table.table_id.as_slice(),
                    &generation,
                    &table.relation_oid,
                    &table.boundary,
                    &last_lsn,
                    &last_class,
                    &last_ordinal,
                    &copy_lsn,
                    &copy_rows,
                ],
            )
            .await
            .map_err(|err| from_driver(&err))?;
    }
    Ok(())
}

/// Move every complete line of `pending` into `ready` as a tuple.
fn take_rows(pending: &mut BytesMut, ready: &mut VecDeque<Tuple>) -> Result<(), CdcError> {
    while let Some(end) = pending.iter().position(|byte| *byte == b'\n') {
        let line = pending.split_to(end + 1);
        ready.push_back(parse_row(&line[..end])?);
    }
    Ok(())
}

/// One COPY text line (no terminator) as a tuple of pgoutput-style datums.
fn parse_row(line: &[u8]) -> Result<Tuple, CdcError> {
    line.split(|byte| *byte == b'\t')
        .map(|field| {
            if field == b"\\N" {
                Ok(Datum::Null)
            } else {
                unescape(field).map(|text| Datum::Text(Bytes::from(text)))
            }
        })
        .collect::<Result<_, _>>()
        .map(Tuple)
}

/// COPY text escapes: `\\ \b \f \n \r \t \v`, `\` plus 1 to 3 octal digits, `\x` plus 1 to 2 hex
/// digits, and `\` before any other byte stands for that byte.
fn unescape(field: &[u8]) -> Result<Vec<u8>, CdcError> {
    let mut out = Vec::with_capacity(field.len());
    let mut bytes = field.iter().copied().peekable();
    while let Some(byte) = bytes.next() {
        if byte != b'\\' {
            out.push(byte);
            continue;
        }
        let escaped = bytes
            .next()
            .ok_or(CdcError::Permanent("copy: dangling backslash"))?;
        out.push(match escaped {
            b'b' => 0x08,
            b'f' => 0x0C,
            b'n' => b'\n',
            b'r' => b'\r',
            b't' => b'\t',
            b'v' => 0x0B,
            b'0'..=b'7' => {
                let mut value = u32::from(escaped - b'0');
                for _ in 0..2 {
                    let Some(digit) = bytes.next_if(|b| (b'0'..=b'7').contains(b)) else {
                        break;
                    };
                    value = value * 8 + u32::from(digit - b'0');
                }
                u8::try_from(value & 0xFF).unwrap_or_default()
            }
            b'x' if bytes.peek().is_some_and(u8::is_ascii_hexdigit) => {
                let mut value = 0u32;
                for _ in 0..2 {
                    let Some(digit) = bytes.next_if(u8::is_ascii_hexdigit) else {
                        break;
                    };
                    value = value * 16 + char::from(digit).to_digit(16).unwrap_or_default();
                }
                u8::try_from(value).unwrap_or_default()
            }
            other => other,
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rows(text: &[u8]) -> Vec<Tuple> {
        let mut pending = BytesMut::from(text);
        let mut ready = VecDeque::new();
        take_rows(&mut pending, &mut ready).expect("rows");
        assert!(pending.is_empty());
        ready.into()
    }

    fn text(value: &[u8]) -> Datum {
        Datum::Text(Bytes::copy_from_slice(value))
    }

    #[test]
    fn copy_text_unescapes_backslash_tab_newline_null_and_literal_null_text() {
        let line = b"a\\\\b\tx\\ty\tz\\nw\t\\N\t\\\\N\t\\\\x5cff\n";
        assert_eq!(
            rows(line),
            vec![Tuple(vec![
                text(b"a\\b"),
                text(b"x\ty"),
                text(b"z\nw"),
                Datum::Null,
                text(b"\\N"),
                text(b"\\x5cff"),
            ])]
        );
    }

    #[test]
    fn copy_text_numeric_escapes_and_unknown_escapes() {
        assert_eq!(unescape(b"\\101\\x41\\q\\0"), Ok(b"AAq\0".to_vec()));
        assert_eq!(unescape(b"\\xZ"), Ok(b"xZ".to_vec()));
        assert_eq!(
            unescape(b"ends\\"),
            Err(CdcError::Permanent("copy: dangling backslash"))
        );
    }

    #[test]
    fn a_partial_line_waits_for_its_terminator() {
        let mut pending = BytesMut::from(&b"1\t2\n3\t"[..]);
        let mut ready = VecDeque::new();
        take_rows(&mut pending, &mut ready).expect("rows");
        assert_eq!(ready.len(), 1);
        assert_eq!(&pending[..], b"3\t");
    }
}
