// SPDX-License-Identifier: Apache-2.0
use super::{
    Check, Harness, KEY, append_one, copies_of, end_of, ensure, hook, read_records, same,
    test_record,
};
use crate::{AppendError, Fault, LogAppend, ReadFrom, RefusedReason};
use std::cmp::Ordering;

/// After `Ok(Appended)` the record reads back at its position and the end is at or above `next`.
pub(super) async fn happy<H: Harness>(h: &H) -> Check {
    let owned = h.log();
    let log = &*owned;
    let stream = h.fresh_stream().await;
    let appended = append_one(log, &stream, KEY, "durable-happy").await?;

    let read = read_records(
        log,
        &stream,
        appended.partition,
        ReadFrom::At(appended.position.clone()),
        1,
    )
    .await?;
    ensure(
        same(&read[0].position, &appended.position)
            && read[0].value == test_record(KEY, "durable-happy").value,
        "the acked record must read back at its position",
    )?;
    let end = end_of(log, &stream, appended.partition).await?;
    ensure(
        matches!(
            end.compare(&appended.next),
            Ok(Ordering::Greater | Ordering::Equal)
        ),
        "the end must be at or above next",
    )?;
    Ok(())
}

/// A definite failure keeps its kind and leaves no copy behind.
pub(super) async fn fault<H: Harness>(h: &H) -> Check {
    let owned = h.log();
    let log = &*owned;
    let stream = h.fresh_stream().await;
    let cases = [
        (
            Fault::Refuse(RefusedReason::NotDurable),
            AppendError::Refused(RefusedReason::NotDurable),
        ),
        (Fault::Unavailable, AppendError::Unavailable),
    ];
    for (index, (injected, expected)) in cases.into_iter().enumerate() {
        hook(h.inject(injected).await, "backend cannot inject this fault")?;
        let test_id = format!("durable-fault-{index}");
        let results = log.append(&stream, &[test_record(KEY, &test_id)]).await;
        ensure(
            matches!(results.as_slice(), [Err(error)] if *error == expected),
            "an injected definite failure must keep its kind",
        )?;
        ensure(
            copies_of(log, &stream, &test_id).await? == 0,
            "a definite failure must leave no copy",
        )?;
    }
    Ok(())
}
