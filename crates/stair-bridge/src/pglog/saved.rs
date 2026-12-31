// SPDX-License-Identifier: Apache-2.0
//! `stair_meta.saved_row` (P13.13 D4, DL-7): the new Lake rows that wait for the change log.
//! Every statement runs on the appender's connection, so a `PgLog` still holds one.

use async_trait::async_trait;
use stair_log::{
    AppendError, LogError, LogRecord, Position, RefusedReason, SAVED_PORTION_BYTES,
    SAVED_PORTION_ROWS, SavedRow, SavedRows, StreamId,
};
use tokio::sync::oneshot;
use tokio::time::timeout;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::Type;
use tokio_postgres::{Client, Row};

use super::append::{self, Work};
use super::{APPEND_DEADLINE, APPENDER_NAME, PgLog, Shared, column, unavailable};
use crate::postgres::PgSession;

/// The oldest rows of one table, cut at `$3` bytes of cells; the first row comes whatever its size.
// shortcut: all `$2` rows are read to sum their bytes; cut in steps when portions of very large
// rows are slow.
const READ: &str = "\
SELECT id, cells FROM ( \
  SELECT id, cells, row_number() OVER w AS n, \
    sum(octet_length(array_to_string(cells, ''))) OVER w AS bytes \
  FROM (SELECT id, cells FROM stair_meta.saved_row \
    WHERE table_id = $1 AND refused IS NULL ORDER BY id LIMIT $2) AS oldest \
  WINDOW w AS (ORDER BY id)) AS sized \
WHERE n = 1 OR bytes <= $3 ORDER BY id";

const REFUSE: &str = "UPDATE stair_meta.saved_row SET refused = $2 WHERE id = $1";

const DELETE: &str = "DELETE FROM stair_meta.saved_row WHERE id = ANY($1)";

/// A saved-row call, queued for the appender.
pub(crate) enum Call {
    Read {
        table: [u8; 16],
        reply: oneshot::Sender<Result<Vec<SavedRow>, LogError>>,
    },
    Refuse {
        id: i64,
        reason: String,
        reply: oneshot::Sender<Result<(), LogError>>,
    },
}

/// Deletes `ids` in the open group's transaction. `false`: some were gone already.
pub(super) async fn delete(client: &Client, ids: &[i64]) -> Result<bool, tokio_postgres::Error> {
    let deleted = client
        .execute_typed(DELETE, &[(&ids, Type::INT8_ARRAY)])
        .await?;
    Ok(usize::try_from(deleted).is_ok_and(|deleted| deleted == ids.len()))
}

/// Runs one call on the appender's session, between two append groups.
pub(super) async fn serve(shared: &Shared, session: &mut Option<PgSession>, call: Call) {
    match call {
        Call::Read { table, reply } => {
            let rows = match timeout(APPEND_DEADLINE, read(shared, session, table)).await {
                Ok(rows) => rows,
                Err(_) => Err(timed_out(session)),
            };
            let _ = reply.send(rows);
        }
        Call::Refuse { id, reason, reply } => {
            let refused = match timeout(APPEND_DEADLINE, refuse(shared, session, id, &reason)).await
            {
                Ok(refused) => refused,
                Err(_) => Err(timed_out(session)),
            };
            let _ = reply.send(refused);
        }
    }
}

/// A statement is still running on the session, so the next call opens a new one.
fn timed_out(session: &mut Option<PgSession>) -> LogError {
    *session = None;
    LogError::Unavailable("postgres timeout".to_owned())
}

async fn client<'a>(
    shared: &Shared,
    session: &'a mut Option<PgSession>,
) -> Result<&'a Client, LogError> {
    if session
        .as_ref()
        .and_then(|open| open.client().ok())
        .is_none_or(Client::is_closed)
    {
        *session = shared.reconnect(APPENDER_NAME).await.ok();
    }
    session
        .as_ref()
        .and_then(|open| open.client().ok())
        .ok_or_else(|| LogError::Unavailable("postgres connection".to_owned()))
}

async fn read(
    shared: &Shared,
    session: &mut Option<PgSession>,
    table: [u8; 16],
) -> Result<Vec<SavedRow>, LogError> {
    let limits = (SAVED_PORTION_ROWS as i64, SAVED_PORTION_BYTES as i64);
    let rows = client(shared, session)
        .await?
        .query_typed(
            READ,
            &[
                (&table.as_slice(), Type::BYTEA),
                (&limits.0, Type::INT8),
                (&limits.1, Type::INT8),
            ],
        )
        .await;
    match rows {
        Ok(rows) => rows.iter().map(saved_row).collect(),
        // No apply has made the table yet.
        Err(error) if error.code() == Some(&SqlState::UNDEFINED_TABLE) => Ok(Vec::new()),
        Err(error) => Err(unavailable(&error)),
    }
}

fn saved_row(row: &Row) -> Result<SavedRow, LogError> {
    Ok(SavedRow {
        id: column(row, 0)?,
        cells: column(row, 1)?,
    })
}

async fn refuse(
    shared: &Shared,
    session: &mut Option<PgSession>,
    id: i64,
    reason: &str,
) -> Result<(), LogError> {
    client(shared, session)
        .await?
        .execute_typed(REFUSE, &[(&id, Type::INT8), (&reason, Type::TEXT)])
        .await
        .map(drop)
        .map_err(|error| unavailable(&error))
}

impl PgLog {
    async fn saved_call<T>(
        &self,
        call: impl FnOnce(oneshot::Sender<Result<T, LogError>>) -> Call,
    ) -> Result<T, LogError> {
        let stopped = || LogError::Unavailable("the appender stopped".to_owned());
        let (reply, answer) = oneshot::channel();
        self.shared
            .appender
            .send(Work::Saved(call(reply)))
            .await
            .map_err(|_| stopped())?;
        answer.await.map_err(|_| stopped())?
    }
}

#[async_trait]
impl SavedRows for PgLog {
    async fn saved_rows(&self, table: [u8; 16]) -> Result<Vec<SavedRow>, LogError> {
        self.saved_call(|reply| Call::Read { table, reply }).await
    }

    async fn append_saved(
        &self,
        stream: &StreamId,
        records: &[LogRecord],
        ids: &[i64],
    ) -> Result<Position, AppendError> {
        append::append(&self.shared, stream, records, ids)
            .await
            .pop()
            .unwrap_or(Err(AppendError::Refused(RefusedReason::InvalidRecord)))
            .map(|appended| appended.next)
    }

    async fn refuse_saved(&self, id: i64, reason: &str) -> Result<(), LogError> {
        let reason = reason.to_owned();
        self.saved_call(|reply| Call::Refuse { id, reason, reply })
            .await
    }
}
