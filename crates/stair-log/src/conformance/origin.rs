// SPDX-License-Identifier: Apache-2.0
use super::{
    Check, Harness, KEY, above, append_numbered, append_one, end_of, ensure, expect_refusal, hook,
    open, read_records,
};
use crate::{ConsumerId, LogError, LogRead, ReadFrom};

const CONSUMER_LABEL: &str = "conformance";

/// A position of another stream is refused by read, report_progress and compare, whether its
/// ordinal would be in range there or not.
pub(super) async fn foreign<H: Harness>(h: &H) -> Check {
    let owned = h.log();
    let log = &*owned;
    let home = h.fresh_stream().await;
    let other = h.fresh_stream().await;
    let consumer = ConsumerId::new(CONSUMER_LABEL);
    let home_records = append_numbered(log, &home, "foreign-home", 4).await?;
    append_numbered(log, &other, "foreign-other", 2).await?;
    let partition = home_records[0].partition;
    let home_end = home_records[3].next.clone();
    let other_end = end_of(log, &other, partition).await?;

    // Baseline: the same boundary works on the stream that minted it.
    drop(open(log, &home, partition, ReadFrom::At(home_end.clone())).await?);
    log.report_progress(&consumer, &home, partition, &home_end)
        .await
        .map_err(|error| format!("report_progress refused its own boundary: {error}"))?;

    // The first is in range on `other`, the second is past its end.
    for foreign in [&home_records[0].next, &home_end] {
        expect_refusal(
            log,
            &other,
            partition,
            ReadFrom::At(foreign.clone()),
            LogError::ForeignPosition,
            "read",
        )
        .await?;
        ensure(
            log.report_progress(&consumer, &other, partition, foreign)
                .await
                == Err(LogError::ForeignPosition),
            "report_progress must refuse a foreign position",
        )?;
        ensure(
            foreign.compare(&other_end) == Err(LogError::ForeignPosition),
            "compare must refuse a foreign position",
        )?;
    }
    Ok(())
}

/// A boundary above the end is `PositionAhead`.
pub(super) async fn ahead<H: Harness>(h: &H) -> Check {
    let owned = h.log();
    let log = &*owned;
    let stream = h.fresh_stream().await;
    let stored = append_numbered(log, &stream, "ahead", 2).await?;
    let partition = stored[0].partition;
    let end = end_of(log, &stream, partition).await?;

    drop(open(log, &stream, partition, ReadFrom::At(end.clone())).await?);
    expect_refusal(
        log,
        &stream,
        partition,
        ReadFrom::At(above(&end)?),
        LogError::PositionAhead,
        "read above the end",
    )
    .await?;
    Ok(())
}

/// A boundary past a truncated-then-refilled position is `Truncated`, once, and the stream ends.
pub(super) async fn refill<H: Harness>(h: &H) -> Check {
    let owned = h.log();
    let log = &*owned;
    let stream = h.fresh_stream().await;
    let stored = append_numbered(log, &stream, "refill", 3).await?;
    let partition = stored[0].partition;
    let old_next = stored[2].next.clone();

    // Baseline: untouched history streams records.
    read_records(
        log,
        &stream,
        partition,
        ReadFrom::At(stored[0].position.clone()),
        1,
    )
    .await?;
    hook(
        h.truncate_and_refill(&stream, partition, &stored[1].position)
            .await,
        "backend cannot truncate and refill a partition",
    )?;
    expect_refusal(
        log,
        &stream,
        partition,
        ReadFrom::At(old_next),
        LogError::Truncated,
        "read across a refill",
    )
    .await?;
    Ok(())
}

/// After a recreate under the same id, no method accepts an old position.
pub(super) async fn oob_recreate<H: Harness>(h: &H) -> Check {
    let owned = h.log();
    let log = &*owned;
    let stream = h.fresh_stream().await;
    let consumer = ConsumerId::new(CONSUMER_LABEL);
    let old = append_one(log, &stream, KEY, "recreate-old").await?;
    let partition = old.partition;

    // Baseline: before the recreate the old boundary is accepted everywhere.
    drop(open(log, &stream, partition, ReadFrom::At(old.next.clone())).await?);
    log.report_progress(&consumer, &stream, partition, &old.next)
        .await
        .map_err(|error| format!("report_progress refused a live boundary: {error}"))?;
    let live_end = end_of(log, &stream, partition).await?;
    ensure(
        old.next.compare(&live_end).is_ok(),
        "compare must accept a live boundary",
    )?;

    hook(
        h.recreate(&stream).await,
        "backend cannot recreate a stream under the same id",
    )?;
    let fresh_end = end_of(log, &stream, partition).await?;
    append_one(log, &stream, KEY, "recreate-new").await?;

    expect_refusal(
        log,
        &stream,
        partition,
        ReadFrom::At(old.next.clone()),
        LogError::ForeignPosition,
        "read",
    )
    .await?;
    ensure(
        log.report_progress(&consumer, &stream, partition, &old.next)
            .await
            == Err(LogError::ForeignPosition),
        "report_progress must refuse an old-instance position",
    )?;
    ensure(
        old.next.compare(&fresh_end) == Err(LogError::ForeignPosition),
        "compare must refuse an old-instance position",
    )?;
    // A position of the new instance reads the new record.
    read_records(log, &stream, partition, ReadFrom::At(fresh_end), 1).await?;
    Ok(())
}
