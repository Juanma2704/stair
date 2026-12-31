// SPDX-License-Identifier: Apache-2.0
use super::{
    Check, Harness, append_numbered, end_of, ends_of, ensure, open, same, starts_of, stays_pending,
    take_records,
};
use crate::{LogAppend, LogError, ReadFrom};

const BATCH_SIZE: usize = 3;

/// Fresh stream: every partition has start = end, a reader at the end waits, and `next`
/// chains from record to record up to the end.
pub(super) async fn check<H: Harness>(h: &H) -> Check {
    let owned = h.log();
    let log = &*owned;
    let stream = h.fresh_stream().await;

    let starts = starts_of(log, &stream).await?;
    let ends = ends_of(log, &stream).await?;
    ensure(
        !ends.is_empty() && starts.len() == ends.len(),
        "start and end lists must name the same, non-empty partition set",
    )?;
    for ((start_partition, start), (partition, end)) in starts.iter().zip(&ends) {
        ensure(
            start_partition == partition && same(start, end),
            "an empty partition must have start = end",
        )?;
    }

    let mut waiting = Vec::new();
    for (partition, end) in &ends {
        let records = open(log, &stream, *partition, ReadFrom::At(end.clone())).await?;
        waiting.push((*partition, end.clone(), records));
    }
    for (_, _, records) in &mut waiting {
        stays_pending(records).await?;
    }

    let appended = append_numbered(log, &stream, "boundaries", BATCH_SIZE).await?;
    let home = appended[0].partition;
    ensure(
        appended.iter().all(|one| one.partition == home),
        "one key reached two partitions",
    )?;
    for pair in appended.windows(2) {
        ensure(
            same(&pair[0].next, &pair[1].position),
            "next must equal the following record's position",
        )?;
    }
    ensure(
        same(
            &appended[BATCH_SIZE - 1].next,
            &end_of(log, &stream, home).await?,
        ),
        "the last next must equal the end",
    )?;
    ensure(
        matches!(log.boundary_at(&stream, -1), Err(LogError::InvalidPosition)),
        "a negative next is InvalidPosition",
    )?;
    let next_offset = i64::from_be_bytes(
        <[u8; 8]>::try_from(appended[BATCH_SIZE - 1].next.ordinal())
            .map_err(|_| "next ordinal must be 8 bytes".to_owned())?,
    );
    let at_next = log
        .boundary_at(&stream, next_offset)
        .map_err(|error| format!("boundary_at failed: {error}"))?;
    ensure(
        same(&at_next, &appended[BATCH_SIZE - 1].next),
        "boundary_at of the next offset must equal Appended.next",
    )?;

    for (partition, old_end, records) in &mut waiting {
        if *partition != home {
            stays_pending(records).await?;
            continue;
        }
        let read = take_records(records, BATCH_SIZE).await?;
        ensure(
            same(&read[0].position, old_end),
            "the first record must sit at the old end",
        )?;
        for (read, appended) in read.iter().zip(&appended) {
            ensure(
                same(&read.position, &appended.position) && same(&read.next, &appended.next),
                "read must report the position and next that append returned",
            )?;
        }
    }
    Ok(())
}
