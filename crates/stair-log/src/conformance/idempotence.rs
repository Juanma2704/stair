// SPDX-License-Identifier: Apache-2.0
use super::{Check, Harness, KEY, append_one, copies_of, ensure, hook};
use crate::Fault;

/// An adapter-internal retry inside one producer session yields one copy.
pub(super) async fn retry<H: Harness>(h: &H) -> Check {
    let owned = h.log();
    let log = &*owned;
    let stream = h.fresh_stream().await;
    hook(
        h.inject(Fault::RetryDuplicate).await,
        "backend cannot force an adapter-internal retry",
    )?;
    append_one(log, &stream, KEY, "idempotence-retry").await?;
    ensure(
        copies_of(log, &stream, "idempotence-retry").await? == 1,
        "an internal retry must leave exactly one copy",
    )?;
    Ok(())
}

/// Across sessions a resend may duplicate; one or two copies both pass (LT-L5 is narrow).
pub(super) async fn new_session<H: Harness>(h: &H) -> Check {
    let owned = h.log();
    let log = &*owned;
    let stream = h.fresh_stream().await;
    append_one(log, &stream, KEY, "idempotence-session").await?;
    hook(
        h.new_session().await,
        "backend cannot start a new producer session",
    )?;
    append_one(log, &stream, KEY, "idempotence-session").await?;
    let copies = copies_of(log, &stream, "idempotence-session").await?;
    ensure(
        matches!(copies, 1 | 2),
        "a resend after a new session must leave one or two copies",
    )?;
    Ok(())
}
