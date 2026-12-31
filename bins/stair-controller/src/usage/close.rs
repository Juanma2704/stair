// SPDX-License-Identifier: Apache-2.0
//! The month close (P20.1 D10, PD14): the 3rd of the next month at 00:00 UTC, after a fold
//! through that instant. The store's fence keeps an older generation from writing it.

use chrono::{Datelike, Days, Months, NaiveTime};
use stair_catalog::{HourRow, Month, UsageError, UsageStore};
use stair_usage::Timestamp;

use super::fold::{Scope, fold_through};

/// Closes every month due by `upto` that is still open, oldest first. Answers the adjustments
/// the folds before each close made.
pub(super) async fn close_due_months(
    store: &dyn UsageStore,
    scope: &Scope<'_>,
    upto: Timestamp,
) -> Result<Vec<HourRow>, UsageError> {
    // Months before the watermark's previous one closed in the pass that folded past their 3rd.
    let folded = store.watermark().await?.unwrap_or(upto);
    let mut first_day = folded
        .date_naive()
        .with_day(1)
        .and_then(|day| day.checked_sub_months(Months::new(1)));
    let closed = store.closed_months().await?;
    let mut late = Vec::new();
    while let Some(day) = first_day {
        let next = day.checked_add_months(Months::new(1));
        let Some(instant) = next
            .and_then(|next| next.checked_add_days(Days::new(2)))
            .map(|third| third.and_time(NaiveTime::MIN).and_utc())
            .filter(|instant| *instant <= upto)
        else {
            break;
        };
        let month = Month::of(day.and_time(NaiveTime::MIN).and_utc());
        if !closed.contains_key(&month) {
            late.extend(fold_through(store, scope, instant).await?);
            store.close_month(month, instant).await?;
        }
        first_day = next;
    }
    Ok(late)
}

#[cfg(test)]
mod tests;
