// SPDX-License-Identifier: Apache-2.0
//! V14: months, splits, fills and adjustments of the hourly fold.

use std::collections::BTreeSet;
use std::sync::Arc;

use chrono::{TimeDelta, TimeZone, Utc};
use stair_catalog::{
    CatalogStoreBackend, HourRow, Month, StoredEvent, UsageQuery, UsageStore, open_usage,
};
use stair_usage::{InstanceId, Kind, OrgId, Subject, TableId, Timestamp, Unit};
use uuid::Uuid;

use super::super::subjects::{ListedSubject, Listing, SizeSource};
use super::{HOUR, HourlyFold};

/// A minute of December 2026 or January 2027, by day of month.
fn dec(day: u32, hour: u32, minute: u32) -> Timestamp {
    Utc.with_ymd_and_hms(2026, 12, day, hour, minute, 0)
        .single()
        .expect("test time")
}

fn jan(day: u32, hour: u32, minute: u32) -> Timestamp {
    Utc.with_ymd_and_hms(2027, 1, day, hour, minute, 0)
        .single()
        .expect("test time")
}

fn event(
    unit: Unit,
    kind: Kind,
    value: u64,
    subject: Option<Subject>,
    received_at: Timestamp,
) -> StoredEvent {
    StoredEvent {
        event_id: InstanceId::random().as_uuid(),
        org: OrgId::new("acme"),
        unit,
        kind,
        value,
        classes: None,
        subject,
        producer: "test".to_owned(),
        received_at,
    }
}

fn requests(start: Timestamp, stop: Timestamp, value: u64, received_at: Timestamp) -> StoredEvent {
    let kind = Kind::Incremental { start, stop };
    event(Unit::Requests, kind, value, None, received_at)
}

fn files(at: Timestamp, bytes: u64, received_at: Timestamp) -> StoredEvent {
    let kind = Kind::Absolute { time: at };
    let subject = Some(Subject::Files);
    event(Unit::StorageFilesBytes, kind, bytes, subject, received_at)
}

fn listing(subject: Subject, source: SizeSource) -> Listing {
    Listing {
        subjects: vec![ListedSubject {
            org: stair_catalog::OrgId::new("acme"),
            subject,
            source,
        }],
        unread: BTreeSet::new(),
    }
}

async fn store() -> Arc<dyn UsageStore> {
    open_usage(&CatalogStoreBackend::Mem, 1)
        .await
        .expect("usage store")
}

async fn insert(store: &Arc<dyn UsageStore>, events: &[StoredEvent]) {
    store.insert_events(events).await.expect("insert");
}

async fn run(fold: &mut HourlyFold, listing: &Listing, now: Timestamp) {
    let orgs = BTreeSet::from([OrgId::new("acme")]);
    fold.run(listing, orgs, now).await.expect("fold");
}

async fn hours(store: &Arc<dyn UsageStore>) -> Vec<HourRow> {
    let query = UsageQuery {
        org: OrgId::new("acme"),
        from: dec(1, 0, 0),
        to: jan(31, 0, 0),
        unit: None,
    };
    store.hours(&query).await.expect("hours")
}

/// `(hour, billed month, value, flagged)` of each row.
fn summary(rows: &[HourRow]) -> Vec<(Timestamp, Month, i64, bool)> {
    rows.iter()
        .map(|row| (row.hour, row.billed_month, row.value, row.flagged))
        .collect()
}

#[tokio::test]
async fn usage_fold_splits_a_window_by_time_with_whole_units_to_the_earlier_hour() {
    let store = store().await;
    let event = requests(dec(10, 10, 30), dec(10, 11, 30), 7, dec(10, 11, 31));
    insert(&store, &[event]).await;
    let mut fold = HourlyFold::new(Arc::clone(&store), None);
    run(&mut fold, &Listing::default(), dec(10, 12, 5)).await;

    let month = Month::of(dec(10, 0, 0));
    assert_eq!(
        summary(&hours(&store).await),
        [
            (dec(10, 10, 0), month, 3, false),
            (dec(10, 11, 0), month, 4, false),
        ]
    );
}

#[tokio::test]
async fn usage_fold_bills_the_month_of_the_hour_until_that_month_closes() {
    let store = store().await;
    let mut fold = HourlyFold::new(Arc::clone(&store), None);
    let window = (dec(31, 10, 0), dec(31, 10, 5));
    // Received in January, before December closes.
    insert(&store, &[requests(window.0, window.1, 5, jan(2, 9, 0))]).await;
    run(&mut fold, &Listing::default(), jan(2, 10, 5)).await;
    run(&mut fold, &Listing::default(), jan(3, 0, 5)).await;
    // The same hour, received after the close: an adjustment in the open month.
    insert(&store, &[requests(window.0, window.1, 2, jan(3, 9, 0))]).await;
    run(&mut fold, &Listing::default(), jan(3, 10, 5)).await;

    let hour = dec(31, 10, 0);
    assert_eq!(
        summary(&hours(&store).await),
        [
            (hour, Month::of(dec(1, 0, 0)), 5, false),
            (hour, Month::of(jan(1, 0, 0)), 2, false),
        ]
    );
}

#[tokio::test]
async fn usage_fold_of_a_closed_month_can_be_rebuilt_from_its_events() {
    let store = store().await;
    let mut fold = HourlyFold::new(Arc::clone(&store), None);
    let events = [
        requests(dec(20, 9, 55), dec(20, 10, 0), 4, dec(20, 10, 1)),
        requests(dec(31, 23, 30), jan(1, 0, 30), 11, jan(1, 1, 0)),
        requests(dec(20, 9, 55), dec(20, 10, 0), 9, jan(4, 1, 0)),
    ];
    insert(&store, &events[..1]).await;
    run(&mut fold, &Listing::default(), dec(20, 11, 5)).await;
    insert(&store, &events[1..2]).await;
    run(&mut fold, &Listing::default(), jan(1, 2, 5)).await;
    run(&mut fold, &Listing::default(), jan(3, 1, 5)).await;
    insert(&store, &events[2..]).await;
    run(&mut fold, &Listing::default(), jan(4, 2, 5)).await;

    let rebuilt = self::store().await;
    let kept = store
        .events_received(dec(1, 0, 0), jan(31, 0, 0))
        .await
        .expect("events");
    insert(&rebuilt, &kept).await;
    let mut fold = HourlyFold::new(Arc::clone(&rebuilt), None);
    run(&mut fold, &Listing::default(), jan(4, 2, 5)).await;

    assert_eq!(hours(&rebuilt).await, hours(&store).await);
    assert_eq!(hours(&store).await.len(), 4);
}

#[tokio::test]
async fn usage_fold_fills_a_missing_sample_for_three_hours_and_no_more() {
    let store = store().await;
    let listing = listing(Subject::Files, SizeSource::Files);
    let mut fold = HourlyFold::new(Arc::clone(&store), None);
    insert(&store, &[files(dec(10, 0, 5), 100, dec(10, 0, 5))]).await;
    for hour in 1..=6 {
        run(&mut fold, &listing, dec(10, hour, 5)).await;
    }

    let month = Month::of(dec(10, 0, 0));
    assert_eq!(
        summary(&hours(&store).await),
        [
            (dec(10, 0, 0), month, 100, false),
            (dec(10, 1, 0), month, 100, true),
            (dec(10, 2, 0), month, 100, true),
            (dec(10, 3, 0), month, 100, true),
        ]
    );
}

#[tokio::test]
async fn usage_fold_writes_a_negative_adjustment_for_a_late_sample_under_a_fill() {
    let store = store().await;
    let listing = listing(Subject::Files, SizeSource::Files);
    let mut fold = HourlyFold::new(Arc::clone(&store), None);
    let sampled = dec(31, 22, 5);
    insert(&store, &[files(sampled, 100, sampled)]).await;
    run(&mut fold, &listing, sampled + HOUR).await;
    run(&mut fold, &listing, sampled + HOUR * 2).await;

    // The open month: the fill is replaced by the real value.
    let filled = dec(31, 23, 0);
    insert(&store, &[files(filled, 60, jan(1, 0, 30))]).await;
    run(&mut fold, &listing, jan(1, 1, 5)).await;
    let month = Month::of(dec(1, 0, 0));
    let replaced = summary(&hours(&store).await);
    assert!(
        replaced.contains(&(filled, month, 60, false)),
        "{replaced:?}"
    );

    // The closed month: its row stays and the open month takes the difference.
    run(&mut fold, &listing, jan(3, 0, 5)).await;
    insert(&store, &[files(filled, 45, jan(3, 0, 30))]).await;
    run(&mut fold, &listing, jan(3, 1, 5)).await;
    let rows = summary(&hours(&store).await);
    assert!(rows.contains(&(filled, month, 60, false)), "{rows:?}");
    let open = Month::of(jan(1, 0, 0));
    assert!(rows.contains(&(filled, open, -15, false)), "{rows:?}");
}

#[tokio::test]
async fn usage_fold_never_bills_a_mirror_even_after_it_leaves_the_list() {
    let store = store().await;
    let table = Subject::Table(TableId(Uuid::from_u128(1)));
    let mirror = listing(table.clone(), SizeSource::Mirror);
    let mut fold = HourlyFold::new(Arc::clone(&store), None);
    let sample = |at: Timestamp| {
        let kind = Kind::Absolute { time: at };
        event(Unit::StorageLakeBytes, kind, 9, Some(table.clone()), at)
    };
    insert(&store, &[sample(dec(10, 0, 2))]).await;
    run(&mut fold, &mirror, dec(10, 1, 5)).await;
    insert(&store, &[sample(dec(10, 1, 2))]).await;
    run(&mut fold, &Listing::default(), dec(10, 2, 5)).await;

    assert_eq!(hours(&store).await, []);
}

#[tokio::test]
async fn usage_fold_leaves_out_an_event_from_the_end_of_the_calendar() {
    let store = store().await;
    let received = dec(10, 0, 30);
    insert(&store, &[files(Timestamp::MAX_UTC, 1, received)]).await;
    let mut fold = HourlyFold::new(Arc::clone(&store), None);
    run(&mut fold, &Listing::default(), dec(10, 1, 5)).await;

    assert_eq!(hours(&store).await, []);
}

#[tokio::test]
async fn usage_fold_drops_events_older_than_thirteen_months() {
    let store = store().await;
    let old = dec(10, 0, 0) - TimeDelta::days(400);
    insert(&store, &[requests(old, old, 1, old)]).await;
    let mut fold = HourlyFold::new(Arc::clone(&store), None);
    run(&mut fold, &Listing::default(), dec(10, 1, 5)).await;

    let kept = store
        .events_received(Timestamp::UNIX_EPOCH, jan(31, 0, 0))
        .await
        .expect("events");
    assert_eq!(kept, []);
}
