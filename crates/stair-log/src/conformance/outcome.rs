// SPDX-License-Identifier: Apache-2.0
use super::{Check, Harness, KEY, append_one, copies_of, ensure, hook, test_record};
use crate::{AppendError, Fault, LogAppend};

/// A lost ack is `OutcomeUnknown`, never `Refused`; zero or one copy exists and none is retried.
pub(super) async fn lose_ack<H: Harness>(h: &H) -> Check {
    let owned = h.log();
    let log = &*owned;
    let stream = h.fresh_stream().await;
    hook(h.inject(Fault::LoseAck).await, "backend cannot lose an ack")?;

    let results = log
        .append(&stream, &[test_record(KEY, "outcome-lose-ack")])
        .await;
    ensure(
        matches!(results.as_slice(), [Err(AppendError::OutcomeUnknown)]),
        "a lost ack must be OutcomeUnknown",
    )?;
    ensure(
        copies_of(log, &stream, "outcome-lose-ack").await? <= 1,
        "the adapter must not retry after OutcomeUnknown",
    )?;
    append_one(log, &stream, KEY, "outcome-after").await?;
    Ok(())
}
