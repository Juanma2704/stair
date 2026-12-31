// SPDX-License-Identifier: Apache-2.0
//! One contract over every usage store backend (V4). Postgres runs only when
//! `STAIR_CATALOG_TEST_POSTGRES_URL` is set.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use stair_catalog::{
    CatalogStoreBackend, CatalogUrl, CloseOutcome, HourRow, InsertReport, Month, StoredEvent,
    UsageError, UsagePool, UsageQuery, UsageStore, open_usage,
};
use stair_usage::{Kind, OrgId, OutputLabel, RequestClass, Subject, TableId, Timestamp, Unit};
use uuid::Uuid;

struct Folder(PathBuf);

impl Folder {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("stair-usage-{}", Uuid::new_v4()));
        std::fs::create_dir(&path).expect("temp folder");
        Self(path)
    }

    fn catalog(&self) -> CatalogStoreBackend {
        sql(&format!("sqlite://{}/catalog.db", self.0.display()))
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn sql(url: &str) -> CatalogStoreBackend {
    CatalogStoreBackend::Sql {
        url: CatalogUrl::parse(url).expect("test url"),
    }
}

/// The fence epoch of every test that does not move it. The fence is one row per database, so
/// tests sharing a Postgres database must share an epoch.
const EPOCH: i64 = 1;

fn postgres_url() -> Option<String> {
    std::env::var("STAIR_CATALOG_TEST_POSTGRES_URL").ok()
}

async fn open(backend: &CatalogStoreBackend) -> Arc<dyn UsageStore> {
    open_usage(backend, EPOCH).await.expect("open usage store")
}

async fn backends(folder: &Folder) -> Vec<(&'static str, Arc<dyn UsageStore>)> {
    let mut backends = vec![
        ("mem", open(&CatalogStoreBackend::Mem).await),
        ("sqlite", open(&folder.catalog()).await),
    ];
    if let Some(url) = postgres_url() {
        backends.push(("postgres", open(&sql(&url)).await));
    }
    backends
}

/// A Postgres database of one test's own, for the laws about the fence and the watermark, which
/// hold one row per database.
struct Scratch {
    server: sqlx::PgPool,
    name: String,
    url: String,
}

impl Scratch {
    async fn new() -> Option<Self> {
        let configured = postgres_url()?;
        let (address, parameters) = match configured.split_once('?') {
            Some((address, parameters)) => (address, format!("?{parameters}")),
            None => (configured.as_str(), String::new()),
        };
        let (server_url, _) = address
            .rsplit_once('/')
            .expect("the test url names a database");
        let name = format!("stair_usage_{}", Uuid::new_v4().simple());
        let server = sqlx::PgPool::connect(&configured).await.expect("connect");
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
            .execute(&server)
            .await
            .expect("create a scratch database");
        let url = format!("{server_url}/{name}{parameters}");
        Some(Self { server, name, url })
    }

    async fn drop_database(self) {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP DATABASE {} WITH (FORCE)",
            self.name
        )))
        .execute(&self.server)
        .await
        .expect("drop the scratch database");
    }
}

/// The backends where two opens reach one database, each database untouched by other tests.
/// `Mem` is left out: every open of it is a new database.
fn durable_backends(
    folder: &Folder,
    scratch: Option<&Scratch>,
) -> Vec<(&'static str, CatalogStoreBackend)> {
    let mut backends = vec![("sqlite", folder.catalog())];
    if let Some(scratch) = scratch {
        backends.push(("postgres", sql(&scratch.url)));
    }
    backends
}

/// A Postgres database outlives a run: each test takes its own org and its own stretch of the
/// calendar, so rows and closed months of earlier runs never meet it.
struct Run {
    org: OrgId,
    base_seconds: i64,
}

impl Run {
    fn new() -> Self {
        let random = Uuid::new_v4().as_u128();
        let month_seconds = 31 * 86_400;
        Self {
            org: OrgId::new(format!("org-{random:032x}")),
            // Somewhere in the years 2100 to 9000.
            base_seconds: 4_102_444_800 + (random % 80_000) as i64 * month_seconds,
        }
    }

    fn at(&self, seconds: i64) -> Timestamp {
        Timestamp::from_timestamp(self.base_seconds + seconds, 0).expect("test time")
    }

    fn event(&self, unit: Unit, received: i64) -> StoredEvent {
        StoredEvent {
            event_id: Uuid::new_v4(),
            org: self.org.clone(),
            unit,
            kind: Kind::Incremental {
                start: self.at(0),
                stop: self.at(300),
            },
            value: 7,
            classes: None,
            subject: None,
            producer: "table_api:test".to_owned(),
            received_at: self.at(received),
        }
    }

    fn hour(&self, hour: i64, billed_month: Month, value: i64) -> HourRow {
        HourRow {
            org: self.org.clone(),
            unit: Unit::Requests,
            subject: None,
            hour: self.at(hour * 3600),
            billed_month,
            value,
            flagged: false,
        }
    }

    fn query(&self, unit: Option<Unit>) -> UsageQuery {
        UsageQuery {
            org: self.org.clone(),
            from: self.at(0),
            to: self.at(48 * 3600),
            unit,
        }
    }
}

#[tokio::test]
async fn events_round_trip_and_a_resent_id_is_stored_once() {
    let folder = Folder::new();
    for (backend, store) in backends(&folder).await {
        let run = Run::new();
        let mut requests = run.event(Unit::Requests, 10);
        requests.classes = Some(BTreeMap::from([
            (RequestClass::Read, 3),
            (RequestClass::Write, 1),
            (RequestClass::Statement, 1),
            (RequestClass::Function, 1),
            (RequestClass::File, 1),
        ]));
        let subjects = [
            Subject::Database,
            Subject::Files,
            Subject::Table(TableId(Uuid::from_u128(5))),
            Subject::Output(OutputLabel("daily:totals".to_owned())),
        ];
        let mut events = vec![requests.clone()];
        for (at, subject) in (11..).zip(subjects) {
            let mut storage = run.event(Unit::StorageLakeBytes, at);
            storage.kind = Kind::Absolute { time: run.at(0) };
            storage.subject = Some(subject);
            events.push(storage);
        }
        let stored = events.clone();
        events.push(requests.clone());

        let first = store.insert_events(&events).await.expect("insert");
        let mut changed = requests;
        changed.value = 999;
        let resent = store.insert_events(&[changed]).await.expect("resend");

        assert_eq!(
            first,
            InsertReport {
                inserted: 5,
                skipped: 1
            },
            "[{backend}]"
        );
        assert_eq!(
            resent,
            InsertReport {
                inserted: 0,
                skipped: 1
            },
            "[{backend}]"
        );
        let read = store
            .events_received(run.at(10), run.at(15))
            .await
            .expect("read");
        assert_eq!(read, stored, "[{backend}]");
        // `from` is included and `to` is not, so adjacent ranges never read an event twice.
        let middle = store
            .events_received(run.at(11), run.at(14))
            .await
            .expect("read a range");
        assert_eq!(middle, stored[1..4], "[{backend}]");
    }
}

#[tokio::test]
async fn an_id_taken_by_another_org_or_unit_is_still_stored() {
    let folder = Folder::new();
    for (backend, store) in backends(&folder).await {
        let (run, other) = (Run::new(), Run::new());
        let first = run.event(Unit::Requests, 10);
        let mut same_org = run.event(Unit::WorkflowSeconds, 11);
        same_org.event_id = first.event_id;
        let mut other_org = other.event(Unit::Requests, 12);
        other_org.event_id = first.event_id;

        let report = store
            .insert_events(&[first, same_org, other_org])
            .await
            .expect("insert");

        assert_eq!((report.inserted, report.skipped), (3, 0), "{backend}");
    }
}

#[tokio::test]
async fn delete_before_removes_only_events_received_before_the_cut() {
    let folder = Folder::new();
    for (backend, store) in backends(&folder).await {
        let run = Run::new();
        let events = [
            run.event(Unit::Requests, 99),
            run.event(Unit::Requests, 100),
            run.event(Unit::Requests, 101),
        ];
        store.insert_events(&events).await.expect("insert");

        // A shared Postgres database may hold older rows, so the count is a lower bound there.
        let deleted = store.delete_before(run.at(100)).await.expect("delete");

        assert!(deleted >= 1, "[{backend}] {deleted}");
        let kept = store
            .events_received(run.at(0), run.at(200))
            .await
            .expect("read");
        assert_eq!(kept, events[1..], "[{backend}]");
    }
}

#[tokio::test]
async fn hours_are_replaced_while_the_month_is_open_and_filtered_on_read() {
    let folder = Folder::new();
    for (backend, store) in backends(&folder).await {
        let run = Run::new();
        let month = Month::of(run.at(0));
        let mut storage = run.hour(1, month, 40);
        storage.unit = Unit::StorageFilesBytes;
        storage.subject = Some(Subject::Files);
        storage.flagged = true;
        let other = HourRow {
            org: Run::new().org,
            ..run.hour(1, month, 5)
        };
        let outside = run.hour(48, month, 6);
        store
            .write_hours(
                &[run.hour(1, month, 1), storage.clone(), other, outside],
                run.at(0),
            )
            .await
            .expect("write");

        store
            .write_hours(&[run.hour(1, month, 2)], run.at(0))
            .await
            .expect("replace");

        let all = store.hours(&run.query(None)).await.expect("read");
        assert_eq!(all, [storage, run.hour(1, month, 2)], "[{backend}]");
        let requests = store
            .hours(&run.query(Some(Unit::Requests)))
            .await
            .expect("read unit");
        assert_eq!(requests, [run.hour(1, month, 2)], "[{backend}]");
    }
}

#[tokio::test]
async fn a_closed_month_refuses_the_whole_write() {
    let folder = Folder::new();
    for (backend, store) in backends(&folder).await {
        let run = Run::new();
        let closed = Month::of(run.at(0));
        let open = Month::of(run.at(40 * 86_400));
        store
            .write_hours(&[run.hour(1, closed, 1)], run.at(0))
            .await
            .expect("write");

        let first = store.close_month(closed, run.at(0)).await.expect("close");
        let second = store.close_month(closed, run.at(1)).await.expect("close");
        let refused = store
            .write_hours(&[run.hour(2, open, 3), run.hour(1, closed, 9)], run.at(0))
            .await;

        assert_eq!(first, CloseOutcome::Closed, "[{backend}]");
        let close_times = store.closed_months().await.expect("closed months");
        assert_eq!(close_times.get(&closed), Some(&run.at(0)), "[{backend}]");
        assert_eq!(close_times.get(&open), None, "[{backend}]");
        assert_eq!(second, CloseOutcome::AlreadyClosed, "[{backend}]");
        assert!(
            matches!(refused, Err(UsageError::ClosedMonth(month)) if month == closed),
            "[{backend}] {refused:?}"
        );
        let rows = store.hours(&run.query(None)).await.expect("read");
        assert_eq!(rows, [run.hour(1, closed, 1)], "[{backend}]");

        // An adjustment to a closed month's hour is billed in an open month.
        store
            .write_hours(&[run.hour(1, open, -1)], run.at(0))
            .await
            .expect("adjustment");
        let rows = store.hours(&run.query(None)).await.expect("read");
        assert_eq!(
            rows,
            [run.hour(1, closed, 1), run.hour(1, open, -1)],
            "[{backend}]"
        );
    }
}

#[tokio::test]
async fn a_sqlite_catalog_gets_usage_db_in_the_same_folder() {
    let folder = Folder::new();
    let run = Run::new();
    let store = open(&folder.catalog()).await;

    store
        .insert_events(&[run.event(Unit::Requests, 0)])
        .await
        .expect("insert");

    assert!(folder.0.join("usage.db").is_file());
    assert!(!folder.0.join("catalog.db").exists());
}

#[tokio::test]
async fn an_in_memory_url_is_refused_as_a_sql_backend() {
    assert!(open_usage(&sql("sqlite::memory:"), EPOCH).await.is_err());
}

#[tokio::test]
async fn the_watermark_moves_only_with_a_write_that_commits() {
    let folder = Folder::new();
    let scratch = Scratch::new().await;
    let mut backends = vec![("mem", CatalogStoreBackend::Mem)];
    backends.extend(durable_backends(&folder, scratch.as_ref()));
    for (backend, catalog) in backends {
        let store = open(&catalog).await;
        let run = Run::new();
        let month = Month::of(run.at(0));
        let before_the_first_fold = store.watermark().await.expect("watermark");

        store.write_hours(&[], run.at(10)).await.expect("write");
        store
            .write_hours(&[run.hour(1, month, 1)], run.at(20))
            .await
            .expect("write");
        store.close_month(month, run.at(30)).await.expect("close");
        let refused = store
            .write_hours(&[run.hour(1, month, 2)], run.at(40))
            .await;

        assert_eq!(before_the_first_fold, None, "[{backend}]");
        assert!(refused.is_err(), "[{backend}]");
        assert_eq!(
            store.watermark().await.expect("watermark"),
            Some(run.at(20)),
            "[{backend}]"
        );
        store.close().await;
    }
    if let Some(scratch) = scratch {
        scratch.drop_database().await;
    }
}

#[tokio::test]
async fn a_newer_epoch_fences_every_write_of_the_older_one() {
    let folder = Folder::new();
    let scratch = Scratch::new().await;
    for (backend, catalog) in durable_backends(&folder, scratch.as_ref()) {
        let run = Run::new();
        let month = Month::of(run.at(0));
        let older = open_usage(&catalog, 1).await.expect("open");
        older
            .insert_events(&[run.event(Unit::Requests, 0)])
            .await
            .expect("insert");

        let newer = open_usage(&catalog, 2).await.expect("take over");

        let inserted = older.insert_events(&[run.event(Unit::Requests, 1)]).await;
        let written = older
            .write_hours(&[run.hour(1, month, 1)], run.at(10))
            .await;
        let closed = older.close_month(month, run.at(10)).await;
        let deleted = older.delete_before(run.at(100)).await;
        let reopened = open_usage(&catalog, 1).await;
        assert!(matches!(inserted, Err(UsageError::Fenced)), "[{backend}]");
        assert!(matches!(written, Err(UsageError::Fenced)), "[{backend}]");
        assert!(matches!(closed, Err(UsageError::Fenced)), "[{backend}]");
        assert!(matches!(deleted, Err(UsageError::Fenced)), "[{backend}]");
        assert!(matches!(reopened, Err(UsageError::Fenced)), "[{backend}]");
        let kept = newer
            .events_received(run.at(0), run.at(200))
            .await
            .expect("read");
        assert_eq!(kept.len(), 1, "[{backend}]");
        assert_eq!(newer.watermark().await.expect("watermark"), None);
        assert!(newer.closed_months().await.expect("months").is_empty());
        newer
            .write_hours(&[run.hour(1, month, 1)], run.at(10))
            .await
            .expect("the newer generation writes");
        older.close().await;
        newer.close().await;
    }
    if let Some(scratch) = scratch {
        scratch.drop_database().await;
    }
}

/// PD16: an edition's migrations share the store's database and its migration table.
#[tokio::test]
async fn an_edition_migrates_the_pool_and_the_store_still_opens() {
    let folder = Folder::new();
    let migrations = Folder::new();
    std::fs::write(
        migrations.0.join("1000_extension.sql"),
        "CREATE TABLE ee_extension (id INTEGER);",
    )
    .expect("write the extension migration");
    let mut extension = sqlx::migrate::Migrator::new(migrations.0.as_path())
        .await
        .expect("read the extension migration");
    extension.set_ignore_missing(true);
    let scratch = Scratch::new().await;
    for (backend, catalog) in durable_backends(&folder, scratch.as_ref()) {
        let store = open(&catalog).await;
        match store.pool() {
            UsagePool::Sqlite(pool) => extension.run(&pool).await,
            UsagePool::Postgres(pool) => extension.run(&pool).await,
        }
        .unwrap_or_else(|error| panic!("[{backend}] extension migration: {error}"));
        store.close().await;
        let after_close = store.watermark().await;

        let reopened = open_usage(&catalog, EPOCH).await;

        assert!(after_close.is_err(), "[{backend}]");
        match reopened {
            Ok(store) => store.close().await,
            Err(error) => panic!("[{backend}] reopen: {error}"),
        }
    }
    if let Some(scratch) = scratch {
        scratch.drop_database().await;
    }
}
