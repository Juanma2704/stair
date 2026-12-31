// SPDX-License-Identifier: Apache-2.0
//! The usage store (P20.1 D6, PD5, PD6): usage events and hourly totals, kept apart from the
//! desired-state tables, with their own migrations and connections.
//!
//! One SQL implementation serves all three backends; `mem`, `sqlite` and `postgres` only build
//! the pool and name their dialect's statements.
//!
//! The store carries its own fence: a SQLite `usage.db` cannot read the catalog's `owner_fence`
//! inside one transaction.

mod mem;
mod postgres;
mod sqlite;

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{Datelike, NaiveDate};
use sqlx::migrate::Migrator;
use sqlx::{PgPool, SqlitePool};
use stair_usage::{
    Kind, OrgId, OutputLabel, RequestClass, Subject, TableId, Timestamp, Unit, UsageEvent,
};
use uuid::Uuid;

use crate::{BackendError, CatalogScheme, CatalogStoreBackend};

/// The usage tables' migrations, separate from the catalog's.
///
/// An edition adds its own to the same database, so this one ignores applied versions it does
/// not know. Those start at 1000.
pub static USAGE_MIGRATOR: Migrator = Migrator {
    ignore_missing: true,
    ..sqlx::migrate!("./usage_migrations")
};

/// A UTC calendar month, written `YYYY-MM`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Month(NaiveDate);

impl Month {
    #[must_use]
    pub fn of(at: Timestamp) -> Self {
        let day = at.date_naive();
        Self(day.with_day(1).expect("every month has a day 1"))
    }

    fn parse(text: &str) -> Option<Self> {
        NaiveDate::parse_from_str(&format!("{text}-01"), "%Y-%m-%d")
            .ok()
            .map(Self)
    }
}

impl fmt::Display for Month {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:04}-{:02}", self.0.year(), self.0.month())
    }
}

/// One accepted event. The fields are those of [`UsageEvent`], except that `producer` is the
/// text the producer sent: it is kept for audit and never interpreted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredEvent {
    pub event_id: Uuid,
    pub org: OrgId,
    pub unit: Unit,
    pub kind: Kind,
    pub value: u64,
    pub classes: Option<BTreeMap<RequestClass, u64>>,
    pub subject: Option<Subject>,
    pub producer: String,
    pub received_at: Timestamp,
}

impl StoredEvent {
    #[must_use]
    pub fn new(event: UsageEvent, producer: String, received_at: Timestamp) -> Self {
        Self {
            event_id: event.event_id,
            org: event.org,
            unit: event.unit,
            kind: event.kind,
            value: event.value,
            classes: event.classes,
            subject: event.subject,
            producer,
            received_at,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InsertReport {
    pub inserted: u64,
    /// Events whose id the store already held for that org and unit.
    pub skipped: u64,
}

/// One org, unit, subject and hour, counted in `billed_month`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HourRow {
    pub org: OrgId,
    pub unit: Unit,
    pub subject: Option<Subject>,
    pub hour: Timestamp,
    pub billed_month: Month,
    /// Negative for a downward adjustment.
    pub value: i64,
    pub flagged: bool,
}

/// The hours of one org in `[from, to)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UsageQuery {
    pub org: OrgId,
    pub from: Timestamp,
    pub to: Timestamp,
    pub unit: Option<Unit>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CloseOutcome {
    Closed,
    AlreadyClosed,
}

#[derive(Debug, thiserror::Error)]
pub enum UsageError {
    #[error(transparent)]
    Backend(#[from] BackendError),
    #[error("usage month {0} is closed")]
    ClosedMonth(Month),
    /// A newer catalog generation holds the store.
    #[error("usage store fenced by a newer generation")]
    Fenced,
    /// A value does not fit its column, or a stored row does not decode.
    #[error("usage store defect: {0}")]
    Defect(&'static str),
}

/// The store's own connections, for the `ee_` tables an edition keeps beside the usage tables.
#[derive(Clone, Debug)]
pub enum UsagePool {
    Sqlite(SqlitePool),
    Postgres(PgPool),
}

/// Every write answers [`UsageError::Fenced`] once a newer generation has opened the store.
#[async_trait]
pub trait UsageStore: Send + Sync + 'static {
    /// Stores each event whose id is new for its org and unit, all in one transaction (UM-2).
    async fn insert_events(&self, events: &[StoredEvent]) -> Result<InsertReport, UsageError>;

    /// Events received in `[from, to)`, oldest first.
    async fn events_received(
        &self,
        from: Timestamp,
        to: Timestamp,
    ) -> Result<Vec<StoredEvent>, UsageError>;

    /// How far the last fold read, or `None` before the first one.
    async fn watermark(&self) -> Result<Option<Timestamp>, UsageError>;

    /// Inserts or replaces the rows and moves the watermark to `folded_through`, in one
    /// transaction. A row of a closed `billed_month` refuses the whole call (UM-7).
    async fn write_hours(
        &self,
        rows: &[HourRow],
        folded_through: Timestamp,
    ) -> Result<(), UsageError>;

    async fn close_month(&self, month: Month, at: Timestamp) -> Result<CloseOutcome, UsageError>;

    /// Every closed month and when it closed.
    async fn closed_months(&self) -> Result<BTreeMap<Month, Timestamp>, UsageError>;

    async fn hours(&self, query: &UsageQuery) -> Result<Vec<HourRow>, UsageError>;

    /// Deletes the events received before the cut and returns how many.
    async fn delete_before(&self, received_before: Timestamp) -> Result<u64, UsageError>;

    fn pool(&self) -> UsagePool;

    /// Closes the pool. Every later call on the store or on [`pool`](Self::pool) fails.
    async fn close(&self);
}

/// Opens the usage store beside `catalog` (PD5): connects, migrates and takes the store's fence
/// at `epoch`, the generation's catalog fence epoch.
///
/// # Errors
///
/// [`UsageError::Fenced`] when a higher epoch holds the store; otherwise a URL the driver does
/// not accept, an in-memory URL given as [`CatalogStoreBackend::Sql`], or a database error.
pub async fn open_usage(
    catalog: &CatalogStoreBackend,
    epoch: i64,
) -> Result<Arc<dyn UsageStore>, UsageError> {
    let pool = match catalog {
        CatalogStoreBackend::Mem => mem::open()?,
        CatalogStoreBackend::Sql { url } if url.is_in_memory_sqlite() => {
            return Err(BackendError::new(
                "CatalogStoreBackend::Sql received an in-memory sqlite URL; use CatalogStoreBackend::Mem instead",
            )
            .into());
        }
        CatalogStoreBackend::Sql { url } => match url.scheme() {
            CatalogScheme::Sqlite => sqlite::open(url)?,
            CatalogScheme::Postgres => postgres::open(url)?,
        },
    };
    let store = SqlUsageStore { pool, epoch };
    store.migrate().await?;
    store.take_fence().await?;
    Ok(Arc::new(store))
}

// A macro, not a generic, for the reason given in `crate::backend`: the body is type-checked
// once per dialect.
macro_rules! on_pool {
    ($dialect:expr, $pool:ident => $body:expr) => {
        match $dialect {
            UsagePool::Sqlite($pool) => $body,
            UsagePool::Postgres($pool) => $body,
        }
    };
}

/// Runs `body` in a transaction that first checks the fence, and commits it. A `?` or `return`
/// inside `body` rolls back.
macro_rules! fenced_write {
    ($store:expr, $tx:ident => $body:block) => {{
        let (begin, read_fence) = match &$store.pool {
            UsagePool::Sqlite(_) => (sqlite::BEGIN_WRITE, SELECT_FENCE),
            UsagePool::Postgres(_) => (postgres::BEGIN_WRITE, postgres::SHARE_FENCE),
        };
        on_pool!(&$store.pool, pool => {
            let mut $tx = pool.begin_with(begin).await.map_err(database_error)?;
            let holder: i64 = sqlx::query_scalar(read_fence)
                .fetch_one(&mut *$tx)
                .await
                .map_err(database_error)?;
            if holder != $store.epoch {
                return Err(UsageError::Fenced);
            }
            let written = $body;
            $tx.commit().await.map_err(database_error)?;
            written
        })
    }};
}

const INSERT_EVENT: &str = "INSERT INTO usage_events (event_id, org, unit, time_us, start_us, \
     stop_us, value, classes, subject, producer, received_at_us) \
     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) ON CONFLICT (org, unit, event_id) DO NOTHING";
const SELECT_EVENTS: &str = "SELECT event_id, org, unit, time_us, start_us, stop_us, value, \
     classes, subject, producer, received_at_us FROM usage_events \
     WHERE received_at_us >= $1 AND received_at_us < $2 ORDER BY received_at_us, event_id";
const DELETE_EVENTS: &str = "DELETE FROM usage_events WHERE received_at_us < $1";
const UPSERT_HOUR: &str = "INSERT INTO usage_hourly (org, unit, subject, hour_us, billed_month, \
     value, flagged) VALUES ($1, $2, $3, $4, $5, $6, $7) \
     ON CONFLICT (org, unit, subject, hour_us, billed_month) \
     DO UPDATE SET value = excluded.value, flagged = excluded.flagged";
const SELECT_HOURS: &str = "SELECT org, unit, subject, hour_us, billed_month, value, flagged \
     FROM usage_hourly WHERE org = $1 AND hour_us >= $2 AND hour_us < $3 \
     AND ($4 IS NULL OR unit = $4) ORDER BY hour_us, unit, subject, billed_month";
const SELECT_CLOSED_MONTHS: &str = "SELECT month, closed_at_us FROM usage_periods";
const CLOSE_MONTH: &str = "INSERT INTO usage_periods (month, closed_at_us) VALUES ($1, $2) \
     ON CONFLICT (month) DO NOTHING";
// `max` answers one row, NULL before the first fold.
const SELECT_WATERMARK: &str = "SELECT max(received_at_us) FROM usage_watermark";
const CLEAR_WATERMARK: &str = "DELETE FROM usage_watermark";
const INSERT_WATERMARK: &str = "INSERT INTO usage_watermark (received_at_us) VALUES ($1)";
const TAKE_FENCE: &str = "UPDATE usage_fence SET epoch = $1 WHERE id = 1 AND epoch <= $1";
const SELECT_FENCE: &str = "SELECT epoch FROM usage_fence WHERE id = 1";

struct SqlUsageStore {
    pool: UsagePool,
    epoch: i64,
}

impl SqlUsageStore {
    async fn migrate(&self) -> Result<(), UsageError> {
        if let UsagePool::Postgres(pool) = &self.pool {
            sqlx::query(postgres::CREATE_SCHEMA)
                .execute(pool)
                .await
                .map_err(database_error)?;
        }
        on_pool!(&self.pool, pool => USAGE_MIGRATOR.run(pool).await).map_err(|error| {
            BackendError::from_source("failed to run usage migrations", error).into()
        })
    }

    async fn take_fence(&self) -> Result<(), UsageError> {
        let taken = on_pool!(&self.pool, pool => {
            sqlx::query(TAKE_FENCE)
                .bind(self.epoch)
                .execute(pool)
                .await
                .map_err(database_error)?
                .rows_affected()
        });
        if taken == 0 {
            return Err(UsageError::Fenced);
        }
        Ok(())
    }
}

#[async_trait]
impl UsageStore for SqlUsageStore {
    async fn insert_events(&self, events: &[StoredEvent]) -> Result<InsertReport, UsageError> {
        let rows = events
            .iter()
            .map(EventColumns::try_from)
            .collect::<Result<Vec<_>, _>>()?;
        let inserted = fenced_write!(self, tx => {
            let mut inserted = 0;
            for row in &rows {
                inserted += sqlx::query(INSERT_EVENT)
                    .bind(row.event_id)
                    .bind(&row.org)
                    .bind(row.unit)
                    .bind(row.time_us)
                    .bind(row.start_us)
                    .bind(row.stop_us)
                    .bind(row.value)
                    .bind(&row.classes)
                    .bind(&row.subject)
                    .bind(&row.producer)
                    .bind(row.received_at_us)
                    .execute(&mut *tx)
                    .await
                    .map_err(database_error)?
                    .rows_affected();
            }
            inserted
        });
        Ok(InsertReport {
            inserted,
            skipped: rows.len() as u64 - inserted,
        })
    }

    async fn events_received(
        &self,
        from: Timestamp,
        to: Timestamp,
    ) -> Result<Vec<StoredEvent>, UsageError> {
        let rows: Vec<EventColumns> = on_pool!(&self.pool, pool => {
            sqlx::query_as(SELECT_EVENTS)
                .bind(from.timestamp_micros())
                .bind(to.timestamp_micros())
                .fetch_all(pool)
                .await
                .map_err(database_error)?
        });
        rows.into_iter().map(StoredEvent::try_from).collect()
    }

    async fn watermark(&self) -> Result<Option<Timestamp>, UsageError> {
        let micros: Option<i64> = on_pool!(&self.pool, pool => {
            sqlx::query_scalar(SELECT_WATERMARK)
                .fetch_one(pool)
                .await
                .map_err(database_error)?
        });
        micros.map(timestamp).transpose()
    }

    async fn write_hours(
        &self,
        rows: &[HourRow],
        folded_through: Timestamp,
    ) -> Result<(), UsageError> {
        // Postgres also locks `usage_periods` against a close that would commit between the
        // check below and this commit. SQLite's write lock already covers it.
        let lock_periods = match &self.pool {
            UsagePool::Sqlite(_) => None,
            UsagePool::Postgres(_) => Some(postgres::LOCK_PERIODS),
        };
        fenced_write!(self, tx => {
            if let Some(lock_periods) = lock_periods {
                sqlx::query(lock_periods).execute(&mut *tx).await.map_err(database_error)?;
            }
            let closed: Vec<(String, i64)> = sqlx::query_as(SELECT_CLOSED_MONTHS)
                .fetch_all(&mut *tx)
                .await
                .map_err(database_error)?;
            for row in rows {
                let month = row.billed_month.to_string();
                if closed.iter().any(|(closed_month, _)| *closed_month == month) {
                    return Err(UsageError::ClosedMonth(row.billed_month));
                }
                sqlx::query(UPSERT_HOUR)
                    .bind(row.org.as_str())
                    .bind(unit_code(row.unit))
                    .bind(row.subject.as_ref().map(ToString::to_string).unwrap_or_default())
                    .bind(row.hour.timestamp_micros())
                    .bind(month)
                    .bind(row.value)
                    .bind(row.flagged)
                    .execute(&mut *tx)
                    .await
                    .map_err(database_error)?;
            }
            sqlx::query(CLEAR_WATERMARK)
                .execute(&mut *tx)
                .await
                .map_err(database_error)?;
            sqlx::query(INSERT_WATERMARK)
                .bind(folded_through.timestamp_micros())
                .execute(&mut *tx)
                .await
                .map_err(database_error)?;
        });
        Ok(())
    }

    async fn close_month(&self, month: Month, at: Timestamp) -> Result<CloseOutcome, UsageError> {
        let inserted_rows = fenced_write!(self, tx => {
            sqlx::query(CLOSE_MONTH)
                .bind(month.to_string())
                .bind(at.timestamp_micros())
                .execute(&mut *tx)
                .await
                .map_err(database_error)?
                .rows_affected()
        });
        Ok(if inserted_rows == 0 {
            CloseOutcome::AlreadyClosed
        } else {
            CloseOutcome::Closed
        })
    }

    async fn closed_months(&self) -> Result<BTreeMap<Month, Timestamp>, UsageError> {
        let rows: Vec<(String, i64)> = on_pool!(&self.pool, pool => {
            sqlx::query_as(SELECT_CLOSED_MONTHS)
                .fetch_all(pool)
                .await
                .map_err(database_error)?
        });
        rows.into_iter()
            .map(|(month, closed_at_us)| {
                let month = Month::parse(&month).ok_or(UsageError::Defect("closed month"))?;
                Ok((month, timestamp(closed_at_us)?))
            })
            .collect()
    }

    async fn hours(&self, query: &UsageQuery) -> Result<Vec<HourRow>, UsageError> {
        let rows: Vec<HourColumns> = on_pool!(&self.pool, pool => {
            sqlx::query_as(SELECT_HOURS)
                .bind(query.org.as_str())
                .bind(query.from.timestamp_micros())
                .bind(query.to.timestamp_micros())
                .bind(query.unit.map(unit_code))
                .fetch_all(pool)
                .await
                .map_err(database_error)?
        });
        rows.into_iter().map(HourRow::try_from).collect()
    }

    async fn delete_before(&self, received_before: Timestamp) -> Result<u64, UsageError> {
        let deleted = fenced_write!(self, tx => {
            sqlx::query(DELETE_EVENTS)
                .bind(received_before.timestamp_micros())
                .execute(&mut *tx)
                .await
                .map_err(database_error)?
                .rows_affected()
        });
        Ok(deleted)
    }

    fn pool(&self) -> UsagePool {
        self.pool.clone()
    }

    async fn close(&self) {
        on_pool!(&self.pool, pool => pool.close().await);
    }
}

fn database_error(error: sqlx::Error) -> UsageError {
    BackendError::from_source("usage store database error", error).into()
}

/// A `usage_events` row.
#[derive(sqlx::FromRow)]
struct EventColumns {
    event_id: Uuid,
    org: String,
    unit: i16,
    time_us: Option<i64>,
    start_us: Option<i64>,
    stop_us: Option<i64>,
    value: i64,
    classes: Option<String>,
    subject: Option<String>,
    producer: String,
    received_at_us: i64,
}

impl TryFrom<&StoredEvent> for EventColumns {
    type Error = UsageError;

    fn try_from(event: &StoredEvent) -> Result<Self, UsageError> {
        let (time_us, start_us, stop_us) = match event.kind {
            Kind::Absolute { time } => (Some(time.timestamp_micros()), None, None),
            Kind::Incremental { start, stop } => (
                None,
                Some(start.timestamp_micros()),
                Some(stop.timestamp_micros()),
            ),
        };
        let classes = event.classes.as_ref().map(|classes| {
            let named: BTreeMap<&str, u64> = classes
                .iter()
                .map(|(class, count)| (class_name(*class), *count))
                .collect();
            serde_json::to_string(&named).expect("string keys and integers always serialize")
        });
        Ok(Self {
            event_id: event.event_id,
            org: event.org.as_str().to_owned(),
            unit: unit_code(event.unit),
            time_us,
            start_us,
            stop_us,
            value: i64::try_from(event.value)
                .map_err(|_| UsageError::Defect("value exceeds the column"))?,
            classes,
            subject: event.subject.as_ref().map(ToString::to_string),
            producer: event.producer.clone(),
            received_at_us: event.received_at.timestamp_micros(),
        })
    }
}

impl TryFrom<EventColumns> for StoredEvent {
    type Error = UsageError;

    fn try_from(row: EventColumns) -> Result<Self, UsageError> {
        let kind = match (row.time_us, row.start_us, row.stop_us) {
            (Some(time), None, None) => Kind::Absolute {
                time: timestamp(time)?,
            },
            (None, Some(start), Some(stop)) => Kind::Incremental {
                start: timestamp(start)?,
                stop: timestamp(stop)?,
            },
            _ => return Err(UsageError::Defect("event times")),
        };
        Ok(Self {
            event_id: row.event_id,
            org: OrgId::new(row.org),
            unit: unit_from_code(row.unit)?,
            kind,
            value: u64::try_from(row.value).map_err(|_| UsageError::Defect("negative value"))?,
            classes: row.classes.as_deref().map(classes_from).transpose()?,
            subject: row.subject.as_deref().map(subject_from).transpose()?,
            producer: row.producer,
            received_at: timestamp(row.received_at_us)?,
        })
    }
}

/// A `usage_hourly` row.
#[derive(sqlx::FromRow)]
struct HourColumns {
    org: String,
    unit: i16,
    subject: String,
    hour_us: i64,
    billed_month: String,
    value: i64,
    flagged: bool,
}

impl TryFrom<HourColumns> for HourRow {
    type Error = UsageError;

    fn try_from(row: HourColumns) -> Result<Self, UsageError> {
        Ok(Self {
            org: OrgId::new(row.org),
            unit: unit_from_code(row.unit)?,
            subject: Some(row.subject.as_str())
                .filter(|subject| !subject.is_empty())
                .map(subject_from)
                .transpose()?,
            hour: timestamp(row.hour_us)?,
            billed_month: Month::parse(&row.billed_month)
                .ok_or(UsageError::Defect("billed month"))?,
            value: row.value,
            flagged: row.flagged,
        })
    }
}

/// The `unit` column. These numbers are stored: never renumber them.
const fn unit_code(unit: Unit) -> i16 {
    match unit {
        Unit::StorageOperationalBytes => 1,
        Unit::StorageLakeBytes => 2,
        Unit::StorageFilesBytes => 3,
        Unit::Requests => 4,
        Unit::WorkflowSeconds => 5,
    }
}

fn unit_from_code(code: i16) -> Result<Unit, UsageError> {
    [
        Unit::StorageOperationalBytes,
        Unit::StorageLakeBytes,
        Unit::StorageFilesBytes,
        Unit::Requests,
        Unit::WorkflowSeconds,
    ]
    .into_iter()
    .find(|unit| unit_code(*unit) == code)
    .ok_or(UsageError::Defect("unit code"))
}

/// A key of the `classes` JSON. These names are stored: never rename them.
const fn class_name(class: RequestClass) -> &'static str {
    match class {
        RequestClass::Read => "read",
        RequestClass::Write => "write",
        RequestClass::Statement => "statement",
        RequestClass::Function => "function",
        RequestClass::File => "file",
    }
}

fn classes_from(json: &str) -> Result<BTreeMap<RequestClass, u64>, UsageError> {
    let named: BTreeMap<String, u64> =
        serde_json::from_str(json).map_err(|_| UsageError::Defect("request classes"))?;
    named
        .into_iter()
        .map(|(name, count)| {
            [
                RequestClass::Read,
                RequestClass::Write,
                RequestClass::Statement,
                RequestClass::Function,
                RequestClass::File,
            ]
            .into_iter()
            .find(|class| class_name(*class) == name)
            .map(|class| (class, count))
            .ok_or(UsageError::Defect("request classes"))
        })
        .collect()
}

/// The inverse of `Subject`'s `Display`.
fn subject_from(text: &str) -> Result<Subject, UsageError> {
    let subject = match text.split_once(':') {
        None if text == "database" => Some(Subject::Database),
        None if text == "files" => Some(Subject::Files),
        Some(("table", id)) => Uuid::parse_str(id)
            .ok()
            .map(|id| Subject::Table(TableId(id))),
        Some(("output", label)) => Some(Subject::Output(OutputLabel(label.to_owned()))),
        _ => None,
    };
    subject.ok_or(UsageError::Defect("subject"))
}

fn timestamp(micros: i64) -> Result<Timestamp, UsageError> {
    Timestamp::from_timestamp_micros(micros).ok_or(UsageError::Defect("time out of range"))
}
