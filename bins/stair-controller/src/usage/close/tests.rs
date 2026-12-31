// SPDX-License-Identifier: Apache-2.0
//! V15: the close, its fence, and what the exporter is told.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use chrono::{NaiveDate, TimeDelta, TimeZone, Utc};
use stair_catalog::{
    CatalogStoreBackend, HourRow, Month, StoredEvent, UsageError, UsageStore, open_usage,
};
use stair_usage::{InstanceId, Kind, OrgId, Timestamp, Unit};

use super::super::export::{ExportError, UsageExport};
use super::super::fold::HourlyFold;
use super::super::subjects::Listing;
use super::super::until_next_run;

fn at(month: u32, day: u32, hour: u32, minute: u32) -> Timestamp {
    let year = if month == 12 { 2026 } else { 2027 };
    Utc.with_ymd_and_hms(year, month, day, hour, minute, 0)
        .single()
        .expect("test time")
}

fn requests(start: Timestamp, value: u64, received_at: Timestamp) -> StoredEvent {
    StoredEvent {
        event_id: InstanceId::random().as_uuid(),
        org: OrgId::new("acme"),
        unit: Unit::Requests,
        kind: Kind::Incremental { start, stop: start },
        value,
        classes: None,
        subject: None,
        producer: "test".to_owned(),
        received_at,
    }
}

async fn run(fold: &mut HourlyFold, now: Timestamp) -> Result<(), UsageError> {
    let orgs = BTreeSet::from([OrgId::new("acme")]);
    fold.run(&Listing::default(), orgs, now).await
}

/// Each hour told, with its rows' `(hour, value)`, and the watermark at the time of the call.
type Told = (Timestamp, Vec<(Timestamp, i64)>, Option<Timestamp>);

#[derive(Default)]
struct Recorder {
    store: Mutex<Option<Arc<dyn UsageStore>>>,
    hours: Mutex<Vec<Told>>,
    days: Mutex<Vec<NaiveDate>>,
}

#[async_trait]
impl UsageExport for Recorder {
    async fn start(&self, store: Arc<dyn UsageStore>, _epoch: i64) -> Result<(), ExportError> {
        *self.store.lock().expect("lock") = Some(store);
        Ok(())
    }

    async fn hour_closed(&self, hour: Timestamp, rows: &[HourRow]) -> Result<(), ExportError> {
        let store = self.store.lock().expect("lock").clone().expect("started");
        let watermark = store.watermark().await.expect("watermark");
        let rows = rows.iter().map(|row| (row.hour, row.value)).collect();
        self.hours
            .lock()
            .expect("lock")
            .push((hour, rows, watermark));
        Ok(())
    }

    async fn day_closed(&self, day: NaiveDate) -> Result<(), ExportError> {
        self.days.lock().expect("lock").push(day);
        Ok(())
    }
}

#[tokio::test]
async fn usage_close_closes_a_month_on_the_third_at_midnight() {
    let store = open_usage(&CatalogStoreBackend::Mem, 1)
        .await
        .expect("usage store");
    let mut fold = HourlyFold::new(Arc::clone(&store), None);
    run(&mut fold, at(1, 2, 23, 5)).await.expect("fold");
    assert_eq!(
        store.closed_months().await.expect("months"),
        BTreeMap::new()
    );

    run(&mut fold, at(1, 3, 0, 5)).await.expect("fold");
    let december = Month::of(at(12, 1, 0, 0));
    assert_eq!(
        store.closed_months().await.expect("months"),
        BTreeMap::from([(december, at(1, 3, 0, 0))])
    );
}

#[tokio::test]
async fn usage_close_is_refused_to_a_fenced_generation() {
    let folder =
        std::env::temp_dir().join(format!("usage-close-{}", InstanceId::random().as_uuid()));
    std::fs::create_dir_all(&folder).expect("folder");
    let url = format!("sqlite://{}/catalog.db", folder.display());
    let catalog = CatalogStoreBackend::Sql {
        url: url.parse().expect("catalog url"),
    };
    let old = open_usage(&catalog, 1).await.expect("old generation");
    let new = open_usage(&catalog, 2).await.expect("new generation");

    let mut fold = HourlyFold::new(Arc::clone(&old), None);
    let refused = run(&mut fold, at(1, 3, 0, 5)).await;

    assert!(matches!(refused, Err(UsageError::Fenced)), "{refused:?}");
    assert_eq!(new.closed_months().await.expect("months"), BTreeMap::new());
    old.close().await;
    new.close().await;
    std::fs::remove_dir_all(&folder).expect("cleanup");
}

#[tokio::test]
async fn usage_close_tells_each_hour_once_after_its_fold_commits() {
    let store = open_usage(&CatalogStoreBackend::Mem, 1)
        .await
        .expect("usage store");
    let recorder = Arc::new(Recorder::default());
    recorder.start(Arc::clone(&store), 1).await.expect("start");
    let mut fold = HourlyFold::new(Arc::clone(&store), Some(recorder.clone()));
    let first = at(12, 10, 22, 0);
    let second = first + TimeDelta::hours(1);
    store
        .insert_events(&[requests(first, 3, at(12, 10, 22, 30))])
        .await
        .expect("insert");
    run(&mut fold, at(12, 10, 23, 5)).await.expect("fold");
    // Late for the first hour, on time for the second.
    store
        .insert_events(&[
            requests(first, 2, at(12, 10, 23, 30)),
            requests(second, 5, at(12, 10, 23, 40)),
        ])
        .await
        .expect("insert");
    run(&mut fold, at(12, 11, 0, 5)).await.expect("fold");
    run(&mut fold, at(12, 11, 0, 30)).await.expect("fold");

    assert_eq!(
        *recorder.hours.lock().expect("lock"),
        [
            (first, vec![(first, 3)], Some(at(12, 10, 23, 4))),
            (
                second,
                vec![(second, 5), (first, 2)],
                Some(at(12, 11, 0, 4))
            ),
        ]
    );
    assert_eq!(
        *recorder.days.lock().expect("lock"),
        [at(12, 10, 0, 0).date_naive()]
    );
}

#[test]
fn usage_close_job_runs_five_past_each_hour() {
    let minutes = |now| until_next_run(now).as_secs() / 60;
    assert_eq!(minutes(at(12, 10, 9, 0)), 5);
    assert_eq!(minutes(at(12, 10, 9, 5)), 60);
    assert_eq!(minutes(at(12, 10, 9, 50)), 15);
}
