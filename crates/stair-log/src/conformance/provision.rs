// SPDX-License-Identifier: Apache-2.0
use super::{Check, Harness, SUITE_SPEC, Stop, ensure, hook, pick, same};
use crate::{LogError, LogRead, ProvisionError, StreamInfo, StreamSpec};
use std::num::NonZeroU32;

async fn ensure_ok<H: Harness>(
    h: &H,
    stream: &crate::StreamId,
    spec: &StreamSpec,
) -> Result<StreamInfo, String> {
    h.provision()
        .ensure(stream, spec)
        .await
        .map_err(|error| format!("ensure refused: {error}"))
}

pub(super) async fn create<H: Harness>(h: &H) -> Check {
    let stream = h.unique_name();
    let info = ensure_ok(h, &stream, &SUITE_SPEC).await?;
    ensure(
        !info.partitions.is_empty()
            && info.partitions.len() <= SUITE_SPEC.partitions.get() as usize,
        "ensure must create between one and spec.partitions partitions",
    )?;
    Ok(())
}

pub(super) async fn idempotent<H: Harness>(h: &H) -> Check {
    let stream = h.unique_name();
    let first = ensure_ok(h, &stream, &SUITE_SPEC).await?;
    let second = ensure_ok(h, &stream, &SUITE_SPEC).await?;
    ensure(
        first == second,
        "a second ensure must return an equal StreamInfo",
    )?;
    Ok(())
}

pub(super) async fn other_spec<H: Harness>(h: &H) -> Check {
    let stream = h.unique_name();
    let first = ensure_ok(h, &stream, &SUITE_SPEC).await?;
    let other = StreamSpec {
        partitions: NonZeroU32::MIN,
        max_record_bytes: SUITE_SPEC.max_record_bytes,
    };
    let second = ensure_ok(h, &stream, &other).await?;
    ensure(
        first == second,
        "a second ensure with another spec must return the first StreamInfo and alter nothing",
    )?;
    Ok(())
}

pub(super) async fn describe_absent<H: Harness>(h: &H) -> Check {
    let stream = h.unique_name();
    for _ in 0..2 {
        let described = h
            .provision()
            .describe(&stream)
            .await
            .map_err(|error| format!("describe refused: {error}"))?;
        ensure(
            described.is_none(),
            "describe of an absent stream must be None, with no side effect",
        )?;
    }
    Ok(())
}

pub(super) async fn fresh_empty<H: Harness>(h: &H) -> Check {
    let owned = h.log();
    let log = &*owned;
    let stream = h.fresh_stream().await;
    let starts = log
        .start_positions(&stream)
        .await
        .map_err(|error| format!("start_positions failed: {error}"))?;
    let ends = log
        .end_positions(&stream)
        .await
        .map_err(|error| format!("end_positions failed: {error}"))?;
    ensure(
        !starts.is_empty(),
        "a fresh stream must list its partitions",
    )?;
    for (partition, start) in &starts {
        let end = pick(ends.clone(), *partition)?;
        ensure(same(start, &end), "a fresh stream must read start = end")?;
    }
    Ok(())
}

/// Runs last: the backend may stay non-durable after the hook.
pub(super) async fn not_durable<H: Harness>(h: &H) -> Check {
    hook(
        h.break_durable_profile().await,
        "the backend cannot break its durable profile",
    )?;
    match h.provision().ensure(&h.unique_name(), &SUITE_SPEC).await {
        Err(ProvisionError::NotDurable) => Ok(()),
        Ok(_) => Err(Stop::Fail(
            "ensure returned Ok on a non-durable profile".to_owned(),
        )),
        Err(error) => Err(Stop::Fail(format!("expected NotDurable, got {error}"))),
    }
}

pub(super) fn retry_log() -> Check {
    ensure(
        LogError::Unavailable("x".to_owned()).is_transient(),
        "Unavailable must be transient",
    )?;
    for permanent in [
        LogError::TailLost,
        LogError::PositionAhead,
        LogError::Truncated,
        LogError::ForeignPosition,
        LogError::InvalidPosition,
        LogError::UnknownStream,
        LogError::UnknownPartition,
        LogError::Gap,
        LogError::ObjectLost {
            first_seq: 0,
            key: String::new(),
        },
    ] {
        ensure(
            !permanent.is_transient(),
            "every LogError other than Unavailable must be permanent",
        )?;
    }
    Ok(())
}

pub(super) fn retry_provision() -> Check {
    ensure(
        ProvisionError::Unavailable("x".to_owned()).is_transient(),
        "Unavailable must be transient",
    )?;
    ensure(
        !ProvisionError::NotDurable.is_transient()
            && !ProvisionError::Refused("x".into()).is_transient(),
        "NotDurable and Refused must be permanent",
    )?;
    Ok(())
}
