// SPDX-License-Identifier: Apache-2.0
use super::{
    Check, Harness, append_numbered, ensure, hook, read_records, read_refusal, same, take_records,
};
use crate::{LogAdmin, LogError, ReadFrom};

const ENTRY_RECORDS: usize = 3;
const KEPT_RECORDS: usize = 2;
const NO_OBJECT: &str = "the log has no separate payload object";

/// After the object is deleted, the read ends with `ObjectLost`, and asking again says the same.
pub(super) async fn object<H: Harness>(h: &H) -> Check {
    let owned = h.log();
    let log = &*owned;
    let stream = h.fresh_stream().await;
    let stored = append_numbered(log, &stream, "lost-object", ENTRY_RECORDS).await?;
    let partition = stored[0].partition;
    hook(h.delete_object(&stream, partition).await, NO_OBJECT)?;

    let first = read_refusal(log, &stream, partition, ReadFrom::Start).await?;
    ensure(
        matches!(first, LogError::ObjectLost { .. }),
        &format!("a lost object must be ObjectLost, got {first:?}"),
    )?;
    let again = read_refusal(log, &stream, partition, ReadFrom::Start).await?;
    ensure(again == first, "a second read must meet the same loss")?;
    Ok(())
}

/// An entry trimmed after its object was deleted is gone, not lost.
pub(super) async fn trimmed<H: Harness>(h: &H) -> Check
where
    H::Log: LogAdmin,
{
    let owned = h.log();
    let log = &*owned;
    let stream = h.fresh_stream().await;
    let lost = append_numbered(log, &stream, "lost-trimmed", ENTRY_RECORDS).await?;
    append_numbered(log, &stream, "lost-kept", KEPT_RECORDS).await?;
    let partition = lost[0].partition;
    let all = read_records(
        log,
        &stream,
        partition,
        ReadFrom::Start,
        ENTRY_RECORDS + KEPT_RECORDS,
    )
    .await?;
    let floor = &all[ENTRY_RECORDS].position;
    hook(h.delete_object(&stream, partition).await, NO_OBJECT)?;
    log.trim_before(&stream, partition, floor)
        .await
        .map_err(|error| format!("trim_before failed: {error}"))?;

    let mut records = super::open(log, &stream, partition, ReadFrom::Start).await?;
    let kept = take_records(&mut records, KEPT_RECORDS).await?;
    ensure(
        same(&kept[0].position, floor),
        "the read must start at the floor",
    )?;
    Ok(())
}
