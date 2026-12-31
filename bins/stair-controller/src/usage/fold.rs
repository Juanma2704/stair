// SPDX-License-Identifier: Apache-2.0
//! The hourly fold (P20.1 D10, PD14): events, read by their receipt, into hourly totals with the
//! month that bills each, fills for missing samples and signed adjustments.
//!
//! A storage value is in byte-hours: one sample of `n` bytes is `n` for its hour.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use chrono::{Months, TimeDelta};
use stair_catalog::{HourRow, Month, StoredEvent, UsageError, UsageQuery, UsageStore};
use stair_metrics::Timer;
use stair_usage::{Kind, OrgId, Subject, Timestamp, Unit, metrics};

use super::close::close_due_months;
use super::export::{UsageExport, announce};
use super::subjects::{Listing, SizeSource};

pub(super) const HOUR: TimeDelta = TimeDelta::hours(1);
/// Events received this recently are left for the next pass: their ingest may still be committing.
const INGEST_LAG: TimeDelta = TimeDelta::minutes(1);
/// The most hours in a row a missing sample is filled (D9).
const MAX_FILLED_HOURS: i32 = 3;
/// No producer window is this long. A longer one is cut, so one event cannot fold millions of hours.
const MAX_WINDOW: TimeDelta = TimeDelta::days(31);
/// How long events are kept (D6).
const EVENT_RETENTION: Months = Months::new(13);

/// The start of the UTC hour holding `at`.
pub(super) fn hour_of(at: Timestamp) -> Timestamp {
    Timestamp::from_timestamp(at.timestamp().div_euclid(3600) * 3600, 0).unwrap_or(at)
}

/// What one pass folds over.
pub(super) struct Scope<'a> {
    /// Every org that may have rows.
    pub(super) orgs: BTreeSet<OrgId>,
    pub(super) listing: &'a Listing,
    /// `(org, subject)` of each CDC mirror, whose samples are never billed.
    pub(super) mirrors: &'a BTreeSet<(OrgId, String)>,
    /// The first hour this pass closes. A change to an earlier one is an adjustment.
    pub(super) first_open: Timestamp,
}

/// The fold of one serving generation.
pub(super) struct HourlyFold {
    store: Arc<dyn UsageStore>,
    export: Option<Arc<dyn UsageExport>>,
    /// Every mirror listed in this generation: one that just left the list may still have a
    /// sample to fold.
    mirrors: BTreeSet<(OrgId, String)>,
}

impl HourlyFold {
    pub(super) fn new(store: Arc<dyn UsageStore>, export: Option<Arc<dyn UsageExport>>) -> Self {
        // Built as a generation starts serving, before the first report or pass.
        metrics::init();
        Self {
            store,
            export,
            mirrors: BTreeSet::new(),
        }
    }

    /// Closes the months that are due, folds up to a minute before `now`, drops events past
    /// their retention and tells the exporter the hours that closed.
    pub(super) async fn run(
        &mut self,
        listing: &Listing,
        mut orgs: BTreeSet<OrgId>,
        now: Timestamp,
    ) -> Result<(), UsageError> {
        let upto = now - INGEST_LAG;
        let watermark = self.store.watermark().await?;
        // Without a new hour to close, a late change would never be announced.
        if watermark.is_some_and(|folded| hour_of(folded) >= hour_of(upto)) {
            return Ok(());
        }
        for listed in &listing.subjects {
            let org = OrgId::new(listed.org.as_str());
            if listed.source == SizeSource::Mirror {
                self.mirrors
                    .insert((org.clone(), listed.subject.to_string()));
            }
            orgs.insert(org);
        }
        let scope = Scope {
            orgs,
            listing,
            mirrors: &self.mirrors,
            first_open: watermark.map_or(hour_of(upto) - HOUR, hour_of),
        };
        let mut late = close_due_months(self.store.as_ref(), &scope, upto).await?;
        late.extend(fold_through(self.store.as_ref(), &scope, upto).await?);
        if let Some(cut) = now.checked_sub_months(EVENT_RETENTION) {
            self.store.delete_before(cut).await?;
        }
        if let Some(export) = &self.export {
            let closed_hours = scope.first_open..hour_of(upto);
            announce(
                export.as_ref(),
                self.store.as_ref(),
                &scope.orgs,
                closed_hours,
                late,
            )
            .await?;
        }
        Ok(())
    }
}

/// Folds the events received from the watermark to `upto`, fills the hours that closed and moves
/// the watermark, all in one write. Answers what it added to hours before `scope.first_open`.
pub(super) async fn fold_through(
    store: &dyn UsageStore,
    scope: &Scope<'_>,
    upto: Timestamp,
) -> Result<Vec<HourRow>, UsageError> {
    let from = store.watermark().await?.unwrap_or(Timestamp::UNIX_EPOCH);
    if from >= upto {
        return Ok(Vec::new());
    }
    let timer = Timer::start();
    let parts: Vec<Part> = store
        .events_received(from, upto)
        .await?
        .into_iter()
        .filter(|event| !is_mirror(event, scope.mirrors) && is_measurable(event))
        .flat_map(parts)
        .collect();
    let fill_from = scope.first_open.max(hour_of(from));
    let end = hour_of(upto);

    let hours = || parts.iter().map(|part| part.hour);
    let load_from = hours().fold(fill_from, Timestamp::min) - HOUR * MAX_FILLED_HOURS;
    let load_to = hours().fold(end, Timestamp::max) + HOUR;
    let orgs: BTreeSet<&OrgId> = scope
        .orgs
        .iter()
        .chain(parts.iter().map(|part| &part.key.0))
        .collect();
    let mut ledger = Ledger {
        closed: store.closed_months().await?,
        series: BTreeMap::new(),
    };
    for org in orgs {
        let query = UsageQuery {
            org: org.clone(),
            from: load_from,
            to: load_to,
            unit: None,
        };
        for row in store.hours(&query).await? {
            ledger.load(row);
        }
    }

    for part in parts {
        ledger.apply(part);
    }
    let mut hour = fill_from;
    while hour < end {
        for listed in &scope.listing.subjects {
            if listed.source != SizeSource::Mirror {
                let key = (
                    OrgId::new(listed.org.as_str()),
                    listed.unit(),
                    listed.subject.to_string(),
                );
                ledger.fill(&key, hour, upto);
            }
        }
        hour += HOUR;
    }

    let (rows, late) = ledger.changes(scope.first_open);
    store.write_hours(&rows, upto).await?;
    // A flagged row in `rows` is a fill of this pass; counted only once it is stored.
    for row in rows.iter().filter(|row| row.flagged) {
        metrics::hour_filled(row.unit);
    }
    metrics::fold_finished(timer);
    Ok(late)
}

/// `(org, unit, subject)`; the subject is empty for a unit without one.
type SeriesKey = (OrgId, Unit, String);

enum Change {
    Add(i64),
    /// A gauge: the hour's total becomes this.
    Sample(i64),
}

/// What one event does to one hour.
struct Part {
    key: SeriesKey,
    subject: Option<Subject>,
    hour: Timestamp,
    received_at: Timestamp,
    change: Change,
}

fn is_mirror(event: &StoredEvent, mirrors: &BTreeSet<(OrgId, String)>) -> bool {
    event.unit == Unit::StorageLakeBytes
        && event
            .subject
            .as_ref()
            .is_some_and(|subject| mirrors.contains(&(event.org.clone(), subject.to_string())))
}

/// Whether a producer can have measured the event's times. Ingest takes any instant, and the
/// hour arithmetic here panics at the ends of the calendar.
fn is_measurable(event: &StoredEvent) -> bool {
    let (first, last) = match event.kind {
        Kind::Absolute { time } => (time, time),
        Kind::Incremental { start, stop } => (start, stop),
    };
    let measurable = first >= Timestamp::UNIX_EPOCH && last <= event.received_at + MAX_WINDOW;
    if !measurable {
        tracing::warn!(event_id = %event.event_id, "usage event with an impossible time left out");
    }
    measurable
}

fn parts(event: StoredEvent) -> Vec<Part> {
    let subject_text = event
        .subject
        .as_ref()
        .map(ToString::to_string)
        .unwrap_or_default();
    let key = (event.org, event.unit, subject_text);
    let part = |hour, change| Part {
        key: key.clone(),
        subject: event.subject.clone(),
        hour,
        received_at: event.received_at,
        change,
    };
    let signed = |value| i64::try_from(value).unwrap_or(i64::MAX);
    match event.kind {
        Kind::Absolute { time } => {
            vec![part(hour_of(time), Change::Sample(signed(event.value)))]
        }
        Kind::Incremental { start, stop } => split(start, stop, event.value)
            .into_iter()
            .map(|(hour, share)| part(hour, Change::Add(signed(share))))
            .collect(),
    }
}

/// `value` over the UTC hours of `[start, stop)` in proportion to time. Each hour but the last
/// takes whole units only, so the shares sum to `value`.
fn split(start: Timestamp, stop: Timestamp, value: u64) -> Vec<(Timestamp, u64)> {
    let start = stop
        .checked_sub_signed(MAX_WINDOW)
        .map_or(start, |earliest| start.max(earliest));
    let micros = |span: TimeDelta| u128::try_from(span.num_microseconds().unwrap_or(0));
    let length = micros(stop - start).unwrap_or(0);
    let mut hour = hour_of(start);
    if length == 0 {
        return vec![(hour, value)];
    }
    let mut shares = Vec::new();
    let mut given = 0;
    while hour < stop {
        let elapsed = micros((hour + HOUR).min(stop) - start).unwrap_or(0);
        let through = u64::try_from(u128::from(value) * elapsed / length).unwrap_or(value);
        shares.push((hour, through - given));
        given = through;
        hour += HOUR;
    }
    shares
}

/// One `(hour, billed month)` total, as it will be written.
#[derive(Default)]
struct Cell {
    value: i64,
    /// What this fold added.
    added: i64,
    flagged: bool,
    changed: bool,
}

#[derive(Default)]
struct Series {
    subject: Option<Subject>,
    hours: BTreeMap<Timestamp, BTreeMap<Month, Cell>>,
}

impl Series {
    /// The hour's value across the months that bill it.
    fn total(&self, hour: Timestamp) -> Option<i64> {
        let months = self.hours.get(&hour)?;
        Some(months.values().map(|cell| cell.value).sum())
    }

    fn is_filled(&self, hour: Timestamp) -> bool {
        self.hours
            .get(&hour)
            .is_some_and(|months| months.values().all(|cell| cell.flagged))
    }
}

/// The stored rows a fold touches, and the month closes that decide who bills a change.
struct Ledger {
    closed: BTreeMap<Month, Timestamp>,
    series: BTreeMap<SeriesKey, Series>,
}

impl Ledger {
    fn load(&mut self, row: HourRow) {
        let subject_text = row
            .subject
            .as_ref()
            .map(ToString::to_string)
            .unwrap_or_default();
        let series = self
            .series
            .entry((row.org, row.unit, subject_text))
            .or_default();
        series.subject = row.subject;
        let cell = Cell {
            value: row.value,
            flagged: row.flagged,
            ..Cell::default()
        };
        series
            .hours
            .entry(row.hour)
            .or_default()
            .insert(row.billed_month, cell);
    }

    /// The hour's own month, or the month of receipt when the hour's closed before it (D10).
    fn billed_month(&self, hour: Timestamp, received_at: Timestamp) -> Month {
        let month = Month::of(hour);
        match self.closed.get(&month) {
            Some(closed_at) if received_at >= *closed_at => Month::of(received_at),
            _ => month,
        }
    }

    fn add(
        &mut self,
        key: &SeriesKey,
        hour: Timestamp,
        received_at: Timestamp,
        value: i64,
        flagged: bool,
    ) {
        let month = self.billed_month(hour, received_at);
        let series = self.series.entry(key.clone()).or_default();
        let cell = series
            .hours
            .entry(hour)
            .or_default()
            .entry(month)
            .or_default();
        cell.value = cell.value.saturating_add(value);
        cell.added = cell.added.saturating_add(value);
        cell.flagged = flagged;
        cell.changed = true;
    }

    fn apply(&mut self, part: Part) {
        let series = self.series.entry(part.key.clone()).or_default();
        series.subject = part.subject;
        match part.change {
            Change::Add(value) => {
                self.add(&part.key, part.hour, part.received_at, value, false);
            }
            Change::Sample(bytes) => {
                let difference = bytes.saturating_sub(series.total(part.hour).unwrap_or(0));
                // A closed hour that was already right needs no adjustment row.
                let month = self.billed_month(part.hour, part.received_at);
                if difference != 0 || month == Month::of(part.hour) {
                    self.add(&part.key, part.hour, part.received_at, difference, false);
                }
            }
        }
    }

    /// Gives an hour with no sample the previous hour's value, flagged, at most
    /// [`MAX_FILLED_HOURS`] in a row (D9, UM-9).
    fn fill(&mut self, key: &SeriesKey, hour: Timestamp, upto: Timestamp) {
        let Some(series) = self.series.get(key) else {
            return;
        };
        if series.hours.contains_key(&hour) {
            return;
        }
        let Some(previous) = series.total(hour - HOUR) else {
            return;
        };
        if (1..=MAX_FILLED_HOURS).all(|back| series.is_filled(hour - HOUR * back)) {
            return;
        }
        self.add(key, hour, upto, previous, true);
    }

    /// The rows to write, and the additions to hours before `first_open`.
    fn changes(self, first_open: Timestamp) -> (Vec<HourRow>, Vec<HourRow>) {
        let mut rows = Vec::new();
        let mut late = Vec::new();
        for ((org, unit, _), series) in self.series {
            for (hour, months) in series.hours {
                for (billed_month, cell) in months {
                    if !cell.changed {
                        continue;
                    }
                    let row = HourRow {
                        org: org.clone(),
                        unit,
                        subject: series.subject.clone(),
                        hour,
                        billed_month,
                        value: cell.value,
                        flagged: cell.flagged,
                    };
                    if hour < first_open && cell.added != 0 {
                        late.push(HourRow {
                            value: cell.added,
                            ..row.clone()
                        });
                    }
                    rows.push(row);
                }
            }
        }
        (rows, late)
    }
}

#[cfg(test)]
mod tests;
