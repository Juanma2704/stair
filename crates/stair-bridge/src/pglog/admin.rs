// SPDX-License-Identifier: Apache-2.0
//! Trim and maintenance (program § 5.3, PD6). The floor comes from the caller only.

use std::time::Duration;

use bytes::{Bytes, BytesMut};
use stair_log::{LogError, Partition, Position, StreamId};
use tokio_postgres::Client;

use crate::postgres::OPEN_LIMIT;

use super::position::seq_of;
use super::read::{closed, edges_on, require_partition};
use super::{
    DRAIN_MIN_AGE, HELD_ALARM_AGE, ORPHAN_GRACE, SEGMENT_TARGET_BYTES, Shared, column, objects,
    unavailable,
};

const LOCK_COUNTER: &str = "\
SELECT s.instance, c.start_seq, c.next_seq, s.dropped_at IS NOT NULL \
FROM stair_meta.log_stream s \
JOIN stair_meta.log_counter c ON c.stream = s.stream AND c.partition = 0 \
WHERE s.stream = $1 FOR UPDATE OF c";

/// Deletes entries wholly below the floor, releases their files and raises the start.
const TRIM: &str = "\
WITH gone AS (DELETE FROM stair_meta.log_entry \
  WHERE stream = $1 AND partition = 0 AND last_seq < $2 \
  RETURNING file_id, coalesce(octet_length(inline), 0) AS inline_len), \
released AS (UPDATE stair_meta.log_file f SET refs = f.refs - g.n \
  FROM (SELECT file_id, count(*)::int AS n FROM gone WHERE file_id IS NOT NULL \
        GROUP BY file_id) g WHERE f.file_id = g.file_id RETURNING f.file_id) \
UPDATE stair_meta.log_counter \
SET start_seq = greatest(start_seq, $2), \
    inline_bytes = inline_bytes - (SELECT coalesce(sum(inline_len), 0) FROM gone) \
WHERE stream = $1 AND partition = 0";

const DRAINABLE: &str = "\
SELECT first_seq, inline FROM stair_meta.log_entry \
WHERE stream = $1 AND partition = 0 AND inline IS NOT NULL \
  AND committed_at < now() - ($2::bigint * interval '1 second') \
ORDER BY first_seq";

const OLDEST_AGE: &str = "\
SELECT extract(epoch FROM now() - min(committed_at))::bigint \
FROM stair_meta.log_entry WHERE stream = $1 AND partition = 0";

pub(super) async fn trim_before(
    shared: &Shared,
    stream: &StreamId,
    partition: Partition,
    boundary: &Position,
) -> Result<Position, LogError> {
    require_partition(partition)?;
    let session = shared.open_session().await?;
    let client = session.client().map_err(|_| closed())?;
    let name = stream.as_str();
    client
        .batch_execute(&format!("BEGIN; {OPEN_LIMIT}"))
        .await
        .map_err(|err| unavailable(&err))?;
    let trimmed = trim_in_transaction(client, name, boundary).await;
    match &trimmed {
        Ok(()) => client
            .batch_execute("COMMIT")
            .await
            .map_err(|err| unavailable(&err))?,
        Err(_) => {
            let _ = client.batch_execute("ROLLBACK").await;
        }
    }
    trimmed?;
    let (instance, start, _) = edges_on(client, name).await?;
    shared.remember_instance(name, &instance);
    maintain(shared, client, name, &instance).await;
    Ok(start)
}

async fn trim_in_transaction(
    client: &Client,
    stream: &str,
    boundary: &Position,
) -> Result<(), LogError> {
    let row = client
        .query_opt(LOCK_COUNTER, &[&stream])
        .await
        .map_err(|err| unavailable(&err))?
        .ok_or(LogError::UnknownStream)?;
    if column::<bool>(&row, 3)? {
        return Err(LogError::UnknownStream);
    }
    let floor = seq_of(&column::<Vec<u8>>(&row, 0)?, boundary)?;
    if floor > column::<i64>(&row, 2)? {
        return Err(LogError::PositionAhead);
    }
    client
        .execute(TRIM, &[&stream, &floor])
        .await
        .map_err(|err| unavailable(&err))?;
    Ok(())
}

/// Bounded maintenance after a trim. Each step logs its own failure; none changes the trim result (PD6).
async fn maintain(shared: &Shared, client: &Client, stream: &str, instance: &Bytes) {
    let steps = [
        ("drain", drain(shared, client, stream, instance).await),
        (
            "delete_unreferenced",
            delete_unreferenced(shared, client).await,
        ),
        (
            "sweep_orphans",
            sweep_orphans(shared, client, stream, instance).await,
        ),
        ("held_alarm", held_alarm(client, stream).await),
    ];
    for (step, outcome) in steps {
        if let Err(error) = outcome {
            tracing::error!(step, stream, %error, "log maintenance failed");
        }
    }
}

/// Moves inline entries older than [`DRAIN_MIN_AGE`] into one S3 segment, oldest first (PG-L2).
/// Sequence numbers, entry ids and frame bytes never change.
async fn drain(
    shared: &Shared,
    client: &Client,
    stream: &str,
    instance: &Bytes,
) -> Result<(), LogError> {
    let age = i64::try_from(DRAIN_MIN_AGE.as_secs()).unwrap_or(i64::MAX);
    let rows = client
        .query(DRAINABLE, &[&stream, &age])
        .await
        .map_err(|err| unavailable(&err))?;
    let mut segment = BytesMut::new();
    let mut moved = Vec::new();
    for row in &rows {
        if segment.len() >= SEGMENT_TARGET_BYTES {
            break;
        }
        let payload = column::<Vec<u8>>(row, 1)?;
        moved.push((
            column::<i64>(row, 0)?,
            segment.len() as i64,
            payload.len() as i64,
        ));
        segment.extend_from_slice(&payload);
    }
    if moved.is_empty() {
        return Ok(());
    }
    let key = shared.next_object_key(instance);
    shared
        .put_object(&key, segment.freeze())
        .await
        .map_err(|()| LogError::Unavailable("object store".to_owned()))?;
    client
        .batch_execute(&format!("BEGIN; {OPEN_LIMIT}"))
        .await
        .map_err(|err| unavailable(&err))?;
    let swapped = swap_for_pointers(client, stream, &key, &moved).await;
    if swapped.is_err() {
        let _ = client.batch_execute("ROLLBACK").await;
        return swapped;
    }
    client
        .batch_execute("COMMIT")
        .await
        .map_err(|err| unavailable(&err))
}

/// One transaction: the file row, each entry's pointer where it is still inline, then the counter.
async fn swap_for_pointers(
    client: &Client,
    stream: &str,
    key: &str,
    moved: &[(i64, i64, i64)],
) -> Result<(), LogError> {
    let io = |err: tokio_postgres::Error| unavailable(&err);
    client
        .query_one(
            "SELECT 1 FROM stair_meta.log_counter WHERE stream = $1 AND partition = 0 FOR UPDATE",
            &[&stream],
        )
        .await
        .map_err(io)?;
    let file_id: i64 = column(
        &client
            .query_one(
                "INSERT INTO stair_meta.log_file (object_key, refs) VALUES ($1, 0) \
                 RETURNING file_id",
                &[&key],
            )
            .await
            .map_err(io)?,
        0,
    )?;
    let (mut refs, mut bytes) = (0_i32, 0_i64);
    for (first_seq, offset, len) in moved {
        let swapped = client
            .execute(
                "UPDATE stair_meta.log_entry \
                 SET inline = NULL, file_id = $3, file_offset = $4, file_len = $5 \
                 WHERE stream = $1 AND partition = 0 AND first_seq = $2 AND inline IS NOT NULL",
                &[&stream, first_seq, &file_id, offset, len],
            )
            .await
            .map_err(io)?;
        if swapped == 1 {
            refs += 1;
            bytes += len;
        }
    }
    client
        .execute(
            "UPDATE stair_meta.log_file SET refs = $2 WHERE file_id = $1",
            &[&file_id, &refs],
        )
        .await
        .map_err(io)?;
    client
        .execute(
            "UPDATE stair_meta.log_counter SET inline_bytes = inline_bytes - $2 \
             WHERE stream = $1 AND partition = 0",
            &[&stream, &bytes],
        )
        .await
        .map_err(io)?;
    Ok(())
}

/// Deletes the object, then its row, for each file a committed read shows at `refs = 0` (PG-L1).
async fn delete_unreferenced(shared: &Shared, client: &Client) -> Result<(), LogError> {
    let rows = client
        .query(
            "SELECT file_id, object_key FROM stair_meta.log_file WHERE refs = 0",
            &[],
        )
        .await
        .map_err(|err| unavailable(&err))?;
    for row in &rows {
        let (file_id, key) = (column::<i64>(row, 0)?, column::<String>(row, 1)?);
        objects::delete(&shared.op, &key)
            .await
            .map_err(|_| LogError::Unavailable("object store".to_owned()))?;
        client
            .execute(
                "DELETE FROM stair_meta.log_file WHERE file_id = $1 AND refs = 0",
                &[&file_id],
            )
            .await
            .map_err(|err| unavailable(&err))?;
    }
    Ok(())
}

/// At most once per `ORPHAN_SWEEP_EVERY` per stream: deletes objects of this
/// instance that no `log_file` row names and that outlast [`ORPHAN_GRACE`].
async fn sweep_orphans(
    shared: &Shared,
    client: &Client,
    stream: &str,
    instance: &Bytes,
) -> Result<(), LogError> {
    if !shared.sweep_due(stream) {
        return Ok(());
    }
    let prefix = objects::instance_prefix(&shared.config.prefix, instance);
    let stored = objects::list(&shared.op, &prefix)
        .await
        .map_err(|_| LogError::Unavailable("object store".to_owned()))?;
    if stored.is_empty() {
        return Ok(());
    }
    let rows = client
        .query(
            "SELECT object_key FROM stair_meta.log_file WHERE object_key = ANY($1)",
            &[&stored],
        )
        .await
        .map_err(|err| unavailable(&err))?;
    let referenced = rows
        .iter()
        .map(|row| column::<String>(row, 0))
        .collect::<Result<Vec<_>, _>>()?;
    for key in stored.iter().filter(|key| !referenced.contains(key)) {
        let old = objects::age(&shared.op, key)
            .await
            .map_err(|_| LogError::Unavailable("object store".to_owned()))?
            .is_some_and(|age| age > ORPHAN_GRACE);
        if old {
            objects::delete(&shared.op, key)
                .await
                .map_err(|_| LogError::Unavailable("object store".to_owned()))?;
        }
    }
    Ok(())
}

/// True when the oldest kept entry is older than [`HELD_ALARM_AGE`].
pub(super) fn held_alarm_due(oldest: Duration) -> bool {
    oldest > HELD_ALARM_AGE
}

async fn held_alarm(client: &Client, stream: &str) -> Result<(), LogError> {
    let row = client
        .query_one(OLDEST_AGE, &[&stream])
        .await
        .map_err(|err| unavailable(&err))?;
    let Some(seconds) = column::<Option<i64>>(&row, 0)? else {
        return Ok(());
    };
    let oldest = Duration::from_secs(u64::try_from(seconds).unwrap_or(0));
    if held_alarm_due(oldest) {
        tracing::error!(
            stream,
            held_secs = seconds,
            "log held behind a stalled trim"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pglog_held_alarm_fires_only_above_the_age() {
        assert!(!held_alarm_due(Duration::from_secs(59 * 60 + 59)));
        assert!(!held_alarm_due(HELD_ALARM_AGE));
        assert!(held_alarm_due(Duration::from_secs(60 * 60 + 1)));
    }
}
