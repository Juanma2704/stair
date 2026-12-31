// SPDX-License-Identifier: Apache-2.0
use std::cmp::Ordering;

use super::{
    Check, Harness, KEY, append_one, end_of, ensure, join_appenders, next_item, open, same,
    spawn_appenders, test_record,
};
use crate::ReadFrom;

const APPENDERS: usize = 8;
const RECORDS_PER_APPENDER: usize = 4;

/// A reader that polls the end while appenders run never sees a lower position after a higher
/// one, never sees the end regress, and sees every acked record.
pub(super) async fn check<H: Harness>(h: &H) -> Check {
    let owned = h.log();
    let log = &*owned;
    let stream = h.fresh_stream().await;
    let seed = append_one(log, &stream, KEY, "visibility-seed").await?;
    let home = seed.partition;
    let mut records = open(log, &stream, home, ReadFrom::At(seed.next.clone())).await?;

    let batches = (0..APPENDERS)
        .map(|appender| {
            (0..RECORDS_PER_APPENDER)
                .map(|index| test_record(KEY, &format!("visibility-{appender}-{index}")))
                .collect()
        })
        .collect();
    let tasks = spawn_appenders(&owned, &stream, batches);

    let mut previous_end = seed.next.clone();
    let mut previous_position = None;
    let mut seen = Vec::new();
    while seen.len() < APPENDERS * RECORDS_PER_APPENDER {
        let record = match next_item(&mut records).await? {
            Some(Ok(record)) => record,
            Some(Err(error)) => return Err(format!("read failed: {error}").into()),
            None => return Err("read ended early".to_owned().into()),
        };
        let rises = match &previous_position {
            None => matches!(
                record.position.compare(&seed.next),
                Ok(Ordering::Greater | Ordering::Equal)
            ),
            Some(previous) => record.position.compare(previous) == Ok(Ordering::Greater),
        };
        ensure(rises, "a lower position became visible after a higher one")?;
        let end = end_of(log, &stream, home).await?;
        ensure(
            matches!(
                end.compare(&previous_end),
                Ok(Ordering::Greater | Ordering::Equal)
            ),
            "the end regressed",
        )?;
        ensure(
            matches!(
                end.compare(&record.next),
                Ok(Ordering::Greater | Ordering::Equal)
            ),
            "a record is visible above the end",
        )?;
        previous_end = end;
        previous_position = Some(record.position.clone());
        seen.push(record);
    }

    for (_, appended) in join_appenders(tasks).await?.iter().flatten() {
        ensure(
            seen.iter()
                .any(|read| same(&read.position, &appended.position)),
            "an acked record never became visible",
        )?;
    }
    Ok(())
}
