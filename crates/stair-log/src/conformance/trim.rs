// SPDX-License-Identifier: Apache-2.0
use std::cmp::Ordering;

use super::{
    Check, Harness, KEY, above, append_numbered, append_one, end_of, ensure, expect_refusal, hook,
    next_item, open, read_records, same, scan, start_of,
};
use crate::{
    Appended, ConsumerId, LogAdmin, LogAppend, LogError, LogRead, Partition, Position, ReadFrom,
    StreamId,
};

const FILLED: usize = 4;
const FLOOR_INDEX: usize = 2;
const CONCURRENT_RECORDS: usize = 40;
const CONSUMER_LABEL: &str = "conformance";

/// Four records, trimmed below the third.
struct Trimmed {
    stored: Vec<Appended>,
    partition: Partition,
    start: Position,
}

async fn trimmed<L: LogAppend + LogAdmin>(
    log: &L,
    stream: &StreamId,
    label: &str,
) -> Result<Trimmed, String> {
    let stored = append_numbered(log, stream, label, FILLED).await?;
    let partition = stored[0].partition;
    let start = log
        .trim_before(stream, partition, &stored[FLOOR_INDEX].position)
        .await
        .map_err(|error| format!("trim_before failed: {error}"))?;
    Ok(Trimmed {
        stored,
        partition,
        start,
    })
}

/// The record at the floor stays; the new start is the floor.
pub(super) async fn exclusive<H: Harness>(h: &H) -> Check
where
    H::Log: LogAdmin,
{
    let owned = h.log();
    let log = &*owned;
    let stream = h.fresh_stream().await;
    let done = trimmed(log, &stream, "trim-exclusive").await?;
    let floor = &done.stored[FLOOR_INDEX].position;

    ensure(
        same(&done.start, floor),
        "trim_before must return the floor",
    )?;
    ensure(
        same(&start_of(log, &stream, done.partition).await?, floor),
        "start_positions must report the floor",
    )?;
    let kept = read_records(log, &stream, done.partition, ReadFrom::Start, 2).await?;
    ensure(
        same(&kept[0].position, floor)
            && same(&kept[1].position, &done.stored[FLOOR_INDEX + 1].position),
        "records at and after the floor must stay readable",
    )?;
    Ok(())
}

pub(super) async fn tail_lost<H: Harness>(h: &H) -> Check
where
    H::Log: LogAdmin,
{
    let owned = h.log();
    let log = &*owned;
    let stream = h.fresh_stream().await;
    let done = trimmed(log, &stream, "trim-tail-lost").await?;
    expect_refusal(
        log,
        &stream,
        done.partition,
        ReadFrom::At(done.stored[0].position.clone()),
        LogError::TailLost,
        "read below the start",
    )
    .await?;
    Ok(())
}

/// The same floor again, and a lower one, leave the start where it is.
pub(super) async fn idempotent_monotonic<H: Harness>(h: &H) -> Check
where
    H::Log: LogAdmin,
{
    let owned = h.log();
    let log = &*owned;
    let stream = h.fresh_stream().await;
    let done = trimmed(log, &stream, "trim-idempotent").await?;
    for boundary in [&done.stored[FLOOR_INDEX], &done.stored[0]] {
        let start = log
            .trim_before(&stream, done.partition, &boundary.position)
            .await;
        ensure(
            matches!(&start, Ok(start) if same(start, &done.start)),
            "a repeated or lower floor must be a no-op returning the start",
        )?;
    }
    ensure(
        scan(log, &stream, done.partition).await?.len() == FILLED - FLOOR_INDEX,
        "a repeated or lower floor must trim nothing",
    )?;
    Ok(())
}

/// A floor above the end trims nothing: refused, or a no-op returning the start.
pub(super) async fn above_end<H: Harness>(h: &H) -> Check
where
    H::Log: LogAdmin,
{
    let owned = h.log();
    let log = &*owned;
    let stream = h.fresh_stream().await;
    let done = trimmed(log, &stream, "trim-above").await?;
    let end = end_of(log, &stream, done.partition).await?;

    let result = log
        .trim_before(&stream, done.partition, &above(&end)?)
        .await;
    ensure(
        matches!(&result, Ok(start) if same(start, &done.start))
            || result == Err(LogError::PositionAhead),
        "a floor above the end must be refused or a no-op",
    )?;
    ensure(
        scan(log, &stream, done.partition).await?.len() == FILLED - FLOOR_INDEX,
        "a floor above the end must trim nothing",
    )?;
    Ok(())
}

/// A floor of another stream is refused and trims nothing, even when its ordinal is in range.
pub(super) async fn foreign<H: Harness>(h: &H) -> Check
where
    H::Log: LogAdmin,
{
    let owned = h.log();
    let log = &*owned;
    let home = h.fresh_stream().await;
    let other = h.fresh_stream().await;
    let home_records = append_numbered(log, &home, "trim-foreign-home", FILLED).await?;
    let other_records = append_numbered(log, &other, "trim-foreign-other", FILLED).await?;
    let partition = other_records[0].partition;

    let result = log
        .trim_before(&other, partition, &home_records[FLOOR_INDEX].position)
        .await;
    ensure(
        result == Err(LogError::ForeignPosition),
        "trim_before must refuse a foreign floor",
    )?;
    ensure(
        scan(log, &other, partition).await?.len() == FILLED,
        "a foreign floor must trim nothing",
    )?;
    Ok(())
}

/// After a recreate, a floor of the old instance is refused.
pub(super) async fn recreate<H: Harness>(h: &H) -> Check
where
    H::Log: LogAdmin,
{
    let owned = h.log();
    let log = &*owned;
    let stream = h.fresh_stream().await;
    let old = append_one(log, &stream, KEY, "trim-recreate-old").await?;
    hook(
        h.recreate(&stream).await,
        "backend cannot recreate a stream under the same id",
    )?;
    append_one(log, &stream, KEY, "trim-recreate-new").await?;

    let result = log.trim_before(&stream, old.partition, &old.next).await;
    ensure(
        result == Err(LogError::ForeignPosition),
        "trim_before must refuse an old-instance floor",
    )?;
    ensure(
        scan(log, &stream, old.partition).await?.len() == 1,
        "an old-instance floor must trim nothing",
    )?;
    Ok(())
}

/// A full trim leaves start = end and reuses no boundary.
pub(super) async fn full<H: Harness>(h: &H) -> Check
where
    H::Log: LogAdmin,
{
    let owned = h.log();
    let log = &*owned;
    let stream = h.fresh_stream().await;
    let stored = append_numbered(log, &stream, "trim-full", 3).await?;
    let partition = stored[0].partition;
    let end = end_of(log, &stream, partition).await?;

    let start = log
        .trim_before(&stream, partition, &end)
        .await
        .map_err(|error| format!("trim_before failed: {error}"))?;
    ensure(same(&start, &end), "a full trim must leave start = end")?;
    ensure(
        same(
            &start_of(log, &stream, partition).await?,
            &end_of(log, &stream, partition).await?,
        ),
        "start_positions and end_positions must agree after a full trim",
    )?;
    let after = append_one(log, &stream, KEY, "trim-full-after").await?;
    ensure(
        after.position.compare(&stored[2].position) == Ok(Ordering::Greater),
        "no boundary may be reused after a full trim",
    )?;
    Ok(())
}

/// Progress far ahead of the floor does not change what trim removes (D-LT3).
pub(super) async fn progress_independent<H: Harness>(h: &H) -> Check
where
    H::Log: LogAdmin,
{
    let owned = h.log();
    let log = &*owned;
    let stream = h.fresh_stream().await;
    let stored = append_numbered(log, &stream, "trim-progress", 3).await?;
    let partition = stored[0].partition;
    let end = end_of(log, &stream, partition).await?;

    // Advisory: refusing the boundary is as valid as accepting it.
    let _ = log
        .report_progress(
            &ConsumerId::new(CONSUMER_LABEL),
            &stream,
            partition,
            &above(&end)?,
        )
        .await;
    let start = log
        .trim_before(&stream, partition, &stored[1].position)
        .await
        .map_err(|error| format!("trim_before failed: {error}"))?;
    ensure(
        same(&start, &stored[1].position),
        "progress must not move the trim floor",
    )?;
    ensure(
        scan(log, &stream, partition).await?.len() == 2,
        "progress must not change what trim removes",
    )?;
    Ok(())
}

/// A reader running during a trim sees no gap: consecutive records, or `TailLost`.
pub(super) async fn concurrent_read<H: Harness>(h: &H) -> Check
where
    H::Log: LogAdmin,
{
    let owned = h.log();
    let log = &*owned;
    let stream = h.fresh_stream().await;
    let stored = append_numbered(log, &stream, "trim-concurrent", CONCURRENT_RECORDS).await?;
    let partition = stored[0].partition;
    let end = stored[CONCURRENT_RECORDS - 1].next.clone();
    let floor = stored[CONCURRENT_RECORDS / 2].position.clone();

    let mut records = open(log, &stream, partition, ReadFrom::Start).await?;
    let trimmer = {
        let log = std::sync::Arc::clone(&owned);
        let stream = stream.clone();
        tokio::spawn(async move { log.trim_before(&stream, partition, &floor).await })
    };
    let mut previous_next: Option<Position> = None;
    loop {
        match next_item(&mut records).await? {
            Some(Ok(record)) => {
                if let Some(previous) = &previous_next {
                    ensure(
                        same(previous, &record.position),
                        "a read during a trim skipped a record",
                    )?;
                }
                let reached_end = same(&record.next, &end);
                previous_next = Some(record.next);
                if reached_end {
                    break;
                }
                tokio::task::yield_now().await;
            }
            Some(Err(LogError::TailLost)) => break,
            Some(Err(error)) => return Err(format!("read failed: {error}").into()),
            None => return Err("read ended early".to_owned().into()),
        }
    }
    trimmer
        .await
        .map_err(|error| format!("the trim task failed: {error}"))?
        .map_err(|error| format!("trim_before failed: {error}"))?;
    Ok(())
}
