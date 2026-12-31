// SPDX-License-Identifier: Apache-2.0
//! Read path (program § 5.2, PD7): a poll loop on a timer (D4).

use std::collections::VecDeque;
use std::sync::Arc;

use bytes::Bytes;
use futures::StreamExt;
use stair_log::{
    ConsumerId, LogError, Partition, Position, ReadFrom, Record, RecordStream, StreamId,
};
use tokio::time::{Instant, sleep};
use tokio_postgres::Client;
use tokio_postgres::types::Type;

use super::position::{lineage_of, position_at, seq_of};
use super::{
    BUSY_POLL_INTERVAL, BUSY_POLL_WINDOW, POLL_INTERVAL, READ_BATCH_ENTRIES, Shared, column, frame,
    objects, unavailable,
};
use crate::postgres::PgSession;

/// The entry holding record `$b - 1`: its id, or NULL when none is kept.
macro_rules! covering {
    ($boundary:literal) => {
        concat!(
            "(SELECT e.entry_id FROM (SELECT last_seq, entry_id FROM stair_meta.log_entry \
             WHERE stream = c.stream AND partition = 0 AND first_seq <= ",
            $boundary,
            " - 1 ORDER BY first_seq DESC LIMIT 1) e WHERE e.last_seq >= ",
            $boundary,
            " - 1)"
        )
    };
}

/// Both edges and their lineage in one statement: one snapshot (D-CT41).
const EDGES: &str = concat!(
    "SELECT s.instance, c.start_seq, c.next_seq, s.dropped_at IS NOT NULL, ",
    covering!("c.start_seq"),
    ", ",
    covering!("c.next_seq"),
    " FROM stair_meta.log_stream s \
     JOIN stair_meta.log_counter c ON c.stream = s.stream AND c.partition = 0 \
     WHERE s.stream = $1"
);

const SNAPSHOT: &str = "\
SELECT s.instance, c.start_seq, c.next_seq, s.dropped_at IS NOT NULL \
FROM stair_meta.log_stream s \
JOIN stair_meta.log_counter c ON c.stream = s.stream AND c.partition = 0 \
WHERE s.stream = $1";

/// One poll in one statement and one snapshot (AW-2): the stream's identity and range, the id of
/// the entry holding cursor `$2 - 1`, then up to `$3` entries from the one covering `$2` on (the
/// primary key bounds the scan). Every row repeats the first five columns; with no entry to read,
/// one row has NULL entry columns.
const POLL: &str = concat!(
    "SELECT s.instance, c.start_seq, c.next_seq, s.dropped_at IS NOT NULL, ",
    covering!("$2"),
    ", e.first_seq, e.last_seq, e.entry_id, e.inline, e.file_offset, e.file_len, \
       e.file_id, f.object_key \
     FROM stair_meta.log_stream s \
     JOIN stair_meta.log_counter c ON c.stream = s.stream AND c.partition = 0 \
     LEFT JOIN LATERAL (SELECT * FROM stair_meta.log_entry \
       WHERE stream = $1 AND partition = 0 AND last_seq >= $2 \
         AND first_seq >= coalesce((SELECT max(first_seq) FROM stair_meta.log_entry \
                                    WHERE stream = $1 AND partition = 0 AND first_seq <= $2), 0) \
       ORDER BY first_seq LIMIT $3) e ON true \
     LEFT JOIN stair_meta.log_file f ON f.file_id = e.file_id \
     WHERE s.stream = $1 ORDER BY e.first_seq"
);

const COVERING_ENTRY: &str = "\
SELECT last_seq, entry_id FROM stair_meta.log_entry \
WHERE stream = $1 AND partition = 0 AND first_seq <= $2 ORDER BY first_seq DESC LIMIT 1";

const UPSERT_PROGRESS: &str = "\
INSERT INTO stair_meta.log_progress (consumer, stream, partition, boundary) \
VALUES ($1, $2, 0, $3) \
ON CONFLICT (consumer, stream, partition) DO UPDATE \
SET boundary = EXCLUDED.boundary, updated_at = now()";

/// Only partition 0 exists (D-PG5).
pub(super) fn require_partition(partition: Partition) -> Result<(), LogError> {
    if partition.index() == 0 {
        Ok(())
    } else {
        Err(LogError::UnknownPartition)
    }
}

/// A stream's identity and range, read in one statement.
pub(super) struct Snapshot {
    pub(super) instance: Bytes,
    pub(super) start: i64,
    pub(super) next: i64,
}

fn live_snapshot(row: Option<&tokio_postgres::Row>) -> Result<Snapshot, LogError> {
    let row = row.ok_or(LogError::UnknownStream)?;
    if column::<bool>(row, 3)? {
        return Err(LogError::UnknownStream);
    }
    Ok(Snapshot {
        instance: Bytes::from(column::<Vec<u8>>(row, 0)?),
        start: column(row, 1)?,
        next: column(row, 2)?,
    })
}

/// `UnknownStream` for a missing or dropped stream (A-PG6).
pub(super) async fn snapshot(client: &Client, stream: &str) -> Result<Snapshot, LogError> {
    let row = client
        .query_opt(SNAPSHOT, &[&stream])
        .await
        .map_err(|err| unavailable(&err))?;
    live_snapshot(row.as_ref())
}

/// The id of the entry holding record `seq`, when one is kept.
async fn entry_holding(client: &Client, stream: &str, seq: i64) -> Result<Option<Bytes>, LogError> {
    let row = client
        .query_opt(COVERING_ENTRY, &[&stream, &seq])
        .await
        .map_err(|err| unavailable(&err))?;
    let Some(row) = row else {
        return Ok(None);
    };
    if column::<i64>(&row, 0)? < seq {
        return Ok(None);
    }
    Ok(Some(Bytes::from(column::<Vec<u8>>(&row, 1)?)))
}

pub(super) async fn edges(
    shared: &Shared,
    stream: &StreamId,
) -> Result<(Position, Position), LogError> {
    let session = shared.open_session().await?;
    let client = session.client().map_err(|_| closed())?;
    let (instance, start, end) = edges_on(client, stream.as_str()).await?;
    shared.remember_instance(stream.as_str(), &instance);
    Ok((start, end))
}

/// The stream instance and both edges, from one statement.
pub(super) async fn edges_on(
    client: &Client,
    stream: &str,
) -> Result<(Bytes, Position, Position), LogError> {
    let row = client
        .query_opt(EDGES, &[&stream])
        .await
        .map_err(|err| unavailable(&err))?;
    let snapshot = live_snapshot(row.as_ref())?;
    let row = row.as_ref().ok_or(LogError::UnknownStream)?;
    let lineage = |index| {
        Ok::<_, LogError>(Bytes::from(
            column::<Option<Vec<u8>>>(row, index)?.unwrap_or_default(),
        ))
    };
    let start = position_at(&snapshot.instance, snapshot.start, lineage(4)?)?;
    let end = position_at(&snapshot.instance, snapshot.next, lineage(5)?)?;
    Ok((snapshot.instance, start, end))
}

pub(super) fn closed() -> LogError {
    LogError::Unavailable("connection closed".to_owned())
}

pub(super) async fn report_progress(
    shared: &Shared,
    consumer: &ConsumerId,
    stream: &StreamId,
    partition: Partition,
    boundary: &Position,
) -> Result<(), LogError> {
    require_partition(partition)?;
    let session = shared.open_session().await?;
    let client = session.client().map_err(|_| closed())?;
    let snapshot = snapshot(client, stream.as_str()).await?;
    seq_of(&snapshot.instance, boundary)?;
    client
        .execute(
            UPSERT_PROGRESS,
            &[
                &consumer.as_str(),
                &stream.as_str(),
                &boundary.to_bytes().as_ref(),
            ],
        )
        .await
        .map_err(|err| unavailable(&err))?;
    Ok(())
}

pub(super) async fn read(
    shared: &Arc<Shared>,
    stream: &StreamId,
    partition: Partition,
    from: ReadFrom,
) -> Result<RecordStream, LogError> {
    require_partition(partition)?;
    let session = shared.open_session().await?;
    let client = session.client().map_err(|_| closed())?;
    let name = stream.as_str();
    let snapshot = snapshot(client, name).await?;
    shared.remember_instance(name, &snapshot.instance);
    let next = match &from {
        ReadFrom::Start => snapshot.start,
        ReadFrom::End => snapshot.next,
        ReadFrom::At(boundary) => {
            let seq = seq_of(&snapshot.instance, boundary)?;
            if seq < snapshot.start {
                return Err(LogError::TailLost);
            }
            if seq > snapshot.next {
                return Err(LogError::PositionAhead);
            }
            seq
        }
    };
    let held = entry_holding(client, name, next - 1).await?;
    if let ReadFrom::At(boundary) = &from {
        let given = lineage_of(boundary)?;
        let differs = !given.is_empty() && held.as_ref() != Some(&given);
        // A missing entry below the start was trimmed; the check cannot fail on it.
        if differs && (held.is_some() || next > snapshot.start) {
            return Err(LogError::Truncated);
        }
    }
    let cursor = Cursor {
        session,
        shared: Arc::clone(shared),
        stream: name.to_owned(),
        instance: snapshot.instance,
        next,
        lineage: held.unwrap_or_default(),
        queue: VecDeque::new(),
        done: false,
        busy_until: Instant::now(),
    };
    Ok(futures::stream::unfold(cursor, Cursor::step).boxed())
}

/// One entry row of a poll.
struct Entry {
    first_seq: i64,
    last_seq: i64,
    entry_id: Bytes,
    body: Body,
}

enum Body {
    Inline(Vec<u8>),
    Pointer {
        file_id: i64,
        key: String,
        offset: i64,
        len: i64,
    },
}

struct Cursor {
    session: PgSession,
    shared: Arc<Shared>,
    stream: String,
    instance: Bytes,
    /// Sequence number of the next record to yield.
    next: i64,
    /// Lineage of the boundary at `next`: the id of the entry holding `next - 1`.
    lineage: Bytes,
    queue: VecDeque<Result<Record, LogError>>,
    /// An error was yielded; the stream ends after it.
    done: bool,
    /// Until then an empty poll waits [`BUSY_POLL_INTERVAL`], not [`POLL_INTERVAL`].
    busy_until: Instant,
}

impl Cursor {
    async fn step(mut self) -> Option<(Result<Record, LogError>, Self)> {
        loop {
            if let Some(item) = self.queue.pop_front() {
                self.done |= item.is_err();
                return Some((item, self));
            }
            if self.done {
                return None;
            }
            match self.poll().await {
                Ok(true) => self.busy_until = Instant::now() + BUSY_POLL_WINDOW,
                Ok(false) if Instant::now() < self.busy_until => sleep(BUSY_POLL_INTERVAL).await,
                Ok(false) => sleep(POLL_INTERVAL).await,
                Err(error) => self.queue.push_back(Err(error)),
            }
        }
    }

    /// One poll. `Ok(true)`: records or a terminal error were queued. `Ok(false)`: nothing visible yet.
    async fn poll(&mut self) -> Result<bool, LogError> {
        let client = self.session.client().map_err(|_| closed())?;
        let rows = client
            .query_typed(
                POLL,
                &[
                    (&self.stream, Type::TEXT),
                    (&self.next, Type::INT8),
                    (&READ_BATCH_ENTRIES, Type::INT8),
                ],
            )
            .await
            .map_err(|err| unavailable(&err))?;
        let snapshot = live_snapshot(rows.first())?;
        if snapshot.instance != self.instance {
            return Err(LogError::ForeignPosition);
        }
        if self.next < snapshot.start {
            return Err(LogError::TailLost);
        }
        if self.next > snapshot.next {
            return Err(LogError::Truncated);
        }
        if !self.lineage.is_empty() {
            let held = column::<Option<Vec<u8>>>(&rows[0], 4)?.map(Bytes::from);
            // A missing entry below the start was trimmed; the check cannot fail on it.
            let trimmed = held.is_none() && self.next - 1 < snapshot.start;
            if !trimmed && held.as_ref() != Some(&self.lineage) {
                return Err(LogError::Truncated);
            }
        }
        let entries = rows
            .iter()
            .filter(|row| !matches!(row.try_get::<_, Option<i64>>(5), Ok(None)))
            .map(entry_at)
            .collect::<Result<Vec<_>, _>>()?;
        let Some(first) = entries.first() else {
            return Ok(false);
        };
        if first.first_seq > self.next {
            let start = snapshot_start(client, &self.stream).await?;
            return Err(if start > self.next {
                LogError::TailLost
            } else {
                LogError::Gap
            });
        }
        let mut frames = Vec::with_capacity(entries.len());
        let fetched = self.frames(&entries, &mut frames).await;
        for (entry, frame) in entries.iter().zip(frames) {
            if entry.first_seq > self.next {
                self.queue.push_back(Err(LogError::Gap));
                break;
            }
            self.emit(entry, &frame)?;
        }
        fetched?;
        Ok(true)
    }

    /// Pushes the payload of each entry, stopping at the first failed run: the entries before it
    /// stay in `frames`. One ranged GET covers a run of entries adjacent in one file.
    async fn frames(&self, entries: &[Entry], frames: &mut Vec<Bytes>) -> Result<(), LogError> {
        let mut at = 0;
        while at < entries.len() {
            let (file_id, key, offset, len) = match &entries[at].body {
                Body::Inline(inline) => {
                    frames.push(Bytes::copy_from_slice(inline));
                    at += 1;
                    continue;
                }
                Body::Pointer {
                    file_id,
                    key,
                    offset,
                    len,
                } => (file_id, key, offset, len),
            };
            let mut end = at + 1;
            let mut run_len = *len;
            while let Some(Entry {
                body:
                    Body::Pointer {
                        file_id: same,
                        offset: next_offset,
                        len: next_len,
                        ..
                    },
                ..
            }) = entries.get(end)
            {
                if same != file_id || *next_offset != offset + run_len {
                    break;
                }
                run_len += next_len;
                end += 1;
            }
            let start = u64::try_from(*offset).map_err(|_| object_failure())?;
            let total = u64::try_from(run_len).map_err(|_| object_failure())?;
            let run = match objects::get_range(&self.shared.op, key, start, total).await {
                Ok(run) if u64::try_from(run.len()) == Ok(total) => run,
                Ok(_) => return Err(self.lost(&entries[at], key).await),
                Err(error) => {
                    // A short object fails the ranged read with a kind that proves nothing; its length does.
                    let gone = definite_loss(error.kind())
                        || objects::is_shorter_than(&self.shared.op, key, start + total)
                            .await
                            .unwrap_or(false);
                    return Err(if gone {
                        self.lost(&entries[at], key).await
                    } else {
                        object_failure()
                    });
                }
            };
            let mut taken = 0;
            for entry in &entries[at..end] {
                let Body::Pointer { len, .. } = &entry.body else {
                    return Err(object_failure());
                };
                let len = usize::try_from(*len).map_err(|_| object_failure())?;
                let part = run.get(taken..taken + len).ok_or_else(object_failure)?;
                frames.push(run.slice_ref(part));
                taken += len;
            }
            at = end;
        }
        Ok(())
    }

    /// The error for an entry whose object is gone: `TailLost` when a trim passed it since the
    /// poll, else `ObjectLost`, with one `error` event that carries no payload (D-PG10).
    async fn lost(&self, entry: &Entry, key: &str) -> LogError {
        let Ok(client) = self.session.client() else {
            return object_failure();
        };
        let Ok(start) = snapshot_start(client, &self.stream).await else {
            return object_failure();
        };
        let error = classify_loss(start, entry.first_seq, entry.last_seq, key);
        if let LogError::ObjectLost { first_seq, key } = &error {
            tracing::error!(stream = %self.stream, first_seq, key, "log object lost");
        }
        error
    }

    /// Queues the records of `entry` at or after the cursor.
    fn emit(&mut self, entry: &Entry, frame: &[u8]) -> Result<(), LogError> {
        let records = frame::decode(frame).map_err(|_| corrupt())?;
        if i64::try_from(records.len()).ok() != Some(entry.last_seq - entry.first_seq + 1) {
            return Err(corrupt());
        }
        for (seq, record) in (entry.first_seq..).zip(records) {
            if seq < self.next {
                continue;
            }
            let position = position_at(&self.instance, seq, self.lineage.clone())?;
            let next = position_at(&self.instance, seq + 1, entry.entry_id.clone())?;
            self.queue.push_back(Ok(Record {
                partition: Partition::new(0),
                position,
                next,
                key: record.key,
                value: record.value,
            }));
            self.lineage = entry.entry_id.clone();
            self.next = seq + 1;
        }
        Ok(())
    }
}

/// The entry in columns 5 to 12 of a poll row.
fn entry_at(row: &tokio_postgres::Row) -> Result<Entry, LogError> {
    let body = match column::<Option<Vec<u8>>>(row, 8)? {
        Some(inline) => Body::Inline(inline),
        None => Body::Pointer {
            file_id: column(row, 11)?,
            key: column(row, 12)?,
            offset: column(row, 9)?,
            len: column(row, 10)?,
        },
    };
    Ok(Entry {
        first_seq: column(row, 5)?,
        last_seq: column(row, 6)?,
        entry_id: Bytes::from(column::<Vec<u8>>(row, 7)?),
        body,
    })
}

async fn snapshot_start(client: &Client, stream: &str) -> Result<i64, LogError> {
    Ok(snapshot(client, stream).await?.start)
}

/// Only these two S3 errors prove the object is gone; any other stays transient (PG-L4).
fn definite_loss(kind: opendal::ErrorKind) -> bool {
    matches!(
        kind,
        opendal::ErrorKind::NotFound | opendal::ErrorKind::RangeNotSatisfied
    )
}

/// An entry trimmed since the poll is `TailLost`, not a loss (PG-L4).
fn classify_loss(start_seq: i64, first_seq: i64, last_seq: i64, key: &str) -> LogError {
    if last_seq < start_seq {
        return LogError::TailLost;
    }
    match u64::try_from(first_seq) {
        Ok(first_seq) => LogError::ObjectLost {
            first_seq,
            key: key.to_owned(),
        },
        Err(_) => LogError::Unavailable("entry sequence".to_owned()),
    }
}

fn object_failure() -> LogError {
    LogError::Unavailable("object store".to_owned())
}

fn corrupt() -> LogError {
    LogError::Unavailable("entry frame".to_owned())
}

#[cfg(test)]
mod tests {
    use opendal::ErrorKind;

    use super::*;

    #[test]
    fn pglog_loss_kind_is_only_not_found_and_short_range() {
        for kind in [ErrorKind::NotFound, ErrorKind::RangeNotSatisfied] {
            assert!(definite_loss(kind), "{kind}");
        }
        for kind in [
            ErrorKind::Unexpected,
            ErrorKind::RateLimited,
            ErrorKind::PermissionDenied,
            ErrorKind::ConfigInvalid,
            ErrorKind::ConditionNotMatch,
        ] {
            assert!(!definite_loss(kind), "{kind}");
        }
    }

    #[test]
    fn pglog_loss_classify_splits_trimmed_from_lost_at_the_start() {
        let lost = |first_seq| LogError::ObjectLost {
            first_seq,
            key: "k".to_owned(),
        };

        assert_eq!(classify_loss(10, 8, 9, "k"), LogError::TailLost);
        assert_eq!(classify_loss(10, 8, 10, "k"), lost(8));
        assert_eq!(classify_loss(0, 8, 9, "k"), lost(8));
        assert!(matches!(
            classify_loss(0, -1, 0, "k"),
            LogError::Unavailable(_)
        ));
    }
}
