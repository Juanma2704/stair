// SPDX-License-Identifier: Apache-2.0
use super::{
    Check, Harness, Stop, append_numbered, ensure, hook, next_item, same, stays_pending,
    take_records,
};
use crate::{LogError, LogRead, Partition, ReadFrom, RecordStream, StreamId, read_checked};

const RECORDS: usize = 5;
const NOT_CHAINED: &str = "the log does not report chained positions";

fn require_chained<L: LogRead>(log: &L) -> Check {
    if log.chained() {
        Ok(())
    } else {
        Err(Stop::NotMet(NOT_CHAINED))
    }
}

async fn checked<L: LogRead>(
    log: &L,
    stream: &StreamId,
    partition: Partition,
    from: ReadFrom,
) -> Result<RecordStream, String> {
    read_checked(log, stream, partition, from)
        .await
        .map_err(|error| format!("read_checked refused: {error}"))
}

/// A contiguous stream reads through `read_checked` from `Start` and `At`, and waits from `End`.
pub(super) async fn contiguous<H: Harness>(h: &H) -> Check {
    let owned = h.log();
    let log = &*owned;
    require_chained(log)?;
    let stream = h.fresh_stream().await;
    let stored = append_numbered(log, &stream, "chained-contiguous", RECORDS).await?;
    let partition = stored[0].partition;
    let mut from_start = checked(log, &stream, partition, ReadFrom::Start).await?;
    let all = take_records(&mut from_start, RECORDS).await?;
    for (record, appended) in all.iter().zip(&stored) {
        ensure(
            same(&record.position, &appended.position),
            "a contiguous stream must read every record",
        )?;
    }
    let mut from_middle = checked(
        log,
        &stream,
        partition,
        ReadFrom::At(stored[2].position.clone()),
    )
    .await?;
    let tail = take_records(&mut from_middle, RECORDS - 2).await?;
    ensure(
        same(&tail[0].position, &stored[2].position),
        "At(b) must start at b",
    )?;
    let mut from_end = checked(log, &stream, partition, ReadFrom::End).await?;
    stays_pending(&mut from_end).await?;
    Ok(())
}

/// After a skipped ordinal, `read_checked` ends with `Gap` and yields nothing after it.
pub(super) async fn gap<H: Harness>(h: &H) -> Check {
    let owned = h.log();
    let log = &*owned;
    require_chained(log)?;
    let stream = h.fresh_stream().await;
    let stored = append_numbered(log, &stream, "chained-gap", RECORDS).await?;
    let partition = stored[0].partition;
    hook(
        h.inject_gap(&stream, partition).await,
        "the backend cannot skip an ordinal",
    )?;

    let mut from_start = checked(log, &stream, partition, ReadFrom::Start).await?;
    let first = take_records(&mut from_start, 1).await?;
    ensure(
        same(&first[0].position, &stored[0].position),
        "the record before the gap must be served",
    )?;
    ensure(
        matches!(next_item(&mut from_start).await?, Some(Err(LogError::Gap))),
        "the record after the gap must be Gap, not a record",
    )?;
    ensure(
        next_item(&mut from_start).await?.is_none(),
        "the stream must end after Gap",
    )?;

    let at = ReadFrom::At(stored[0].next.clone());
    let mut at_gap = checked(log, &stream, partition, at).await?;
    ensure(
        matches!(next_item(&mut at_gap).await?, Some(Err(LogError::Gap))),
        "At(b) whose first record is not b must be Gap",
    )?;
    Ok(())
}
