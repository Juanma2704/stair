// SPDX-License-Identifier: Apache-2.0
//! The controller's hourly storage pass (P20.1 D9, PD12): database and file sizes, a sample for
//! each table no task has sampled lately, and zero for each subject that left the list.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DurationRound, TimeDelta};
use stair_bridge::iceberg::size::{FileManifests, ManifestSizes, current_bytes};
use stair_bridge::table_sql::{Param, Statement};
use stair_bridge::{IcebergCatalog, LakeTableRef, SecretSource};
use stair_catalog::{OrgId, StoredEvent, UsageError, UsageStore};
use stair_usage::{Clock, InstanceId, Kind, Subject, SystemClock, Timestamp, Unit, storage_id};
use tokio::task::JoinSet;

use super::subjects::{Catalogs, ListError, Listing, SizeSource};
use crate::config::OrgDbAdmin;
use crate::names::storage::org_database;
use crate::org::org_pg_config;
use crate::provision::steps::{admin_config, open};

/// A listed table with no sample for this many whole hours is sampled here.
const FILL_HOURS: TimeDelta = TimeDelta::hours(3);
/// How far back samples are read: the filled hours and the one that held the last sample.
const HISTORY: TimeDelta = TimeDelta::hours(4);
/// Org databases summed for files at once.
const FILES_CONNECTIONS: usize = 8;
/// The longest one size read may take, so one stuck database or catalog cannot hold the pass.
const READ_TIMEOUT: Duration = Duration::from_secs(60);

const DATABASE_SIZES: &str = "SELECT coalesce(json_object_agg(datname, \
     pg_database_size(datname)), '{}')::text FROM pg_database WHERE datname = ANY($1::text[])";
const FILES_SIZE: &str = "SELECT coalesce(sum(size), 0)::text FROM stair_files.files \
     WHERE archived_at IS NULL AND NOT is_delete_marker";

/// Reads on the org Postgres server. Errors carry no secret and are only logged.
#[async_trait]
pub(super) trait OrgServer: Send + Sync + 'static {
    /// The one text value `statement` answers, in the org's database, or in the maintenance
    /// database for `None`.
    async fn value(&self, org: Option<&OrgId>, statement: &Statement) -> Result<String, String>;
}

/// The billed bytes of one Iceberg table.
#[async_trait]
pub(super) trait LakeSizes: Send + Sync + 'static {
    async fn bytes(&self, table: &LakeTableRef) -> Result<u64, String>;
}

struct OwningRole(OrgDbAdmin);

#[async_trait]
impl OrgServer for OwningRole {
    async fn value(&self, org: Option<&OrgId>, statement: &Statement) -> Result<String, String> {
        let pg = &self.0;
        let mut session = match org {
            Some(org) => org_pg_config(pg, org)
                .map_err(|failure| format!("{failure:?}"))?
                .connect_provisioned()
                .await
                .map_err(|error| error.redacted_message().to_owned())?,
            None => {
                let password = SecretSource::from_env()
                    .resolve(&pg.password)
                    .map_err(|_| "org database secret unreadable".to_owned())?;
                open(pg, &password, &pg.maintenance_database)
                    .await
                    .map_err(|failure| format!("{failure:?}"))?
            }
        };
        let row = session.query_row_text(statement).await;
        session.close().await;
        row.map_err(|error| error.redacted_message().to_owned())?
            .into_iter()
            .next()
            .flatten()
            .ok_or_else(|| "no value".to_owned())
    }
}

/// Loads each table with the controller's own catalog credential.
struct AdminCatalog;

#[async_trait]
impl LakeSizes for AdminCatalog {
    async fn bytes(&self, table: &LakeTableRef) -> Result<u64, String> {
        let catalog = IcebergCatalog::connect(&admin_config()?, &SecretSource::from_env())
            .await
            .map_err(|error| error.to_string())?;
        let ident = table.ident().map_err(|error| error.to_string())?;
        let loaded = catalog
            .load_table(&ident)
            .await
            .map_err(|error| error.to_string())?;
        // Read a few times a day at most, and only for idle tables: no manifest cache is kept.
        current_bytes(&loaded, &mut ManifestSizes::<FileManifests>::default())
            .await
            .map_err(|error| error.to_string())
    }
}

#[derive(Debug, thiserror::Error)]
pub(super) enum SampleError {
    #[error(transparent)]
    List(#[from] ListError),
    #[error(transparent)]
    Store(#[from] UsageError),
}

/// `(org, unit, subject)`.
type Key = (String, Unit, String);

fn key(org: &str, unit: Unit, subject: &Subject) -> Key {
    (org.to_owned(), unit, subject.to_string())
}

/// The newest stored sample of one key.
struct Latest {
    time: Timestamp,
    value: u64,
    subject: Subject,
}

pub(super) struct Sampler {
    catalogs: Catalogs,
    server: Arc<dyn OrgServer>,
    lake: Arc<dyn LakeSizes>,
    store: Arc<dyn UsageStore>,
    clock: Arc<dyn Clock>,
    instance: InstanceId,
}

impl Sampler {
    pub(super) fn new(catalogs: Catalogs, pg: OrgDbAdmin, store: Arc<dyn UsageStore>) -> Self {
        Self {
            catalogs,
            server: Arc::new(OwningRole(pg)),
            lake: Arc::new(AdminCatalog),
            store,
            clock: Arc::new(SystemClock),
            instance: InstanceId::random(),
        }
    }

    /// One pass. A size that cannot be read is left out, for the fold to fill.
    pub(super) async fn run(&self) -> Result<(), SampleError> {
        let now = self.clock.now();
        let hour = now.duration_trunc(TimeDelta::hours(1)).unwrap_or(now);
        let listing = self.catalogs.list().await?;
        let latest = self.latest_samples(hour).await?;
        let mut events = self.departed(&listing, &latest, now);
        events.extend(self.database_sizes(&listing, now).await);
        events.extend(self.files_sizes(&listing, now).await);
        // Stored before the table loads, which may take long with a slow catalog.
        self.insert(events).await?;
        let tables = self.idle_table_sizes(&listing, &latest, hour, now).await;
        self.insert(tables).await?;
        Ok(())
    }

    /// Stamps the receipt at the write: the fold reads by it, so it must not lie in the past.
    async fn insert(&self, events: Vec<StoredEvent>) -> Result<(), UsageError> {
        let received_at = self.clock.now();
        let events: Vec<_> = events
            .into_iter()
            .map(|event| StoredEvent {
                received_at,
                ..event
            })
            .collect();
        self.store.insert_events(&events).await?;
        Ok(())
    }

    async fn latest_samples(&self, hour: Timestamp) -> Result<BTreeMap<Key, Latest>, UsageError> {
        let received = self
            .store
            .events_received(hour - HISTORY, hour + TimeDelta::hours(1))
            .await?;
        let mut latest = BTreeMap::<Key, Latest>::new();
        for event in received {
            let (Kind::Absolute { time }, Some(subject)) = (event.kind, event.subject) else {
                continue;
            };
            let key = key(event.org.as_str(), event.unit, &subject);
            if latest.get(&key).is_none_or(|seen| seen.time <= time) {
                let sample = Latest {
                    time,
                    value: event.value,
                    subject,
                };
                latest.insert(key, sample);
            }
        }
        Ok(latest)
    }

    /// A zero for each subject whose newest sample holds bytes and that is no longer listed.
    fn departed(
        &self,
        listing: &Listing,
        latest: &BTreeMap<Key, Latest>,
        now: Timestamp,
    ) -> Vec<StoredEvent> {
        let listed: BTreeSet<Key> = listing
            .subjects
            .iter()
            .map(|one| key(one.org.as_str(), one.unit(), &one.subject))
            .collect();
        latest
            .iter()
            .filter(|(key, last)| {
                last.value > 0 && !listed.contains(*key) && !listing.unread.contains(&key.0)
            })
            .map(|((org, unit, _), last)| self.event(org, *unit, last.subject.clone(), 0, now))
            .collect()
    }

    /// Every org database, in one query.
    async fn database_sizes(&self, listing: &Listing, now: Timestamp) -> Vec<StoredEvent> {
        let orgs: BTreeMap<String, &OrgId> = listing
            .subjects
            .iter()
            .filter(|one| one.source == SizeSource::Database)
            .map(|one| (org_database(&one.org), &one.org))
            .collect();
        if orgs.is_empty() {
            return Vec::new();
        }
        let databases = Param::TextArray(orgs.keys().cloned().collect());
        let statement = Statement::rendered(DATABASE_SIZES.to_owned(), vec![databases]);
        let sizes = timed(self.server.value(None, &statement))
            .await
            .and_then(|json| {
                serde_json::from_str::<BTreeMap<String, u64>>(&json)
                    .map_err(|error| error.to_string())
            });
        let sizes = match sizes {
            Ok(sizes) => sizes,
            Err(error) => {
                tracing::warn!(%error, "usage database sizes unread");
                return Vec::new();
            }
        };
        sizes
            .into_iter()
            .filter_map(|(database, bytes)| {
                let org = orgs.get(&database)?.as_str();
                let unit = Unit::StorageOperationalBytes;
                Some(self.event(org, unit, Subject::Database, bytes, now))
            })
            .collect()
    }

    /// One org database at a time per connection, [`FILES_CONNECTIONS`] at once.
    async fn files_sizes(&self, listing: &Listing, now: Timestamp) -> Vec<StoredEvent> {
        let mut orgs = listing
            .subjects
            .iter()
            .filter(|one| one.source == SizeSource::Files)
            .map(|one| one.org.clone());
        let statement = Statement::rendered(FILES_SIZE.to_owned(), Vec::new());
        let mut reads = JoinSet::new();
        let mut events = Vec::new();
        loop {
            for org in orgs.by_ref().take(FILES_CONNECTIONS - reads.len()) {
                let (server, statement) = (Arc::clone(&self.server), statement.clone());
                reads.spawn(async move {
                    let bytes = timed(server.value(Some(&org), &statement))
                        .await
                        .and_then(|sum| sum.parse::<u64>().map_err(|error| error.to_string()));
                    (org, bytes)
                });
            }
            let Some(read) = reads.join_next().await else {
                return events;
            };
            match read {
                Ok((org, Ok(bytes))) => {
                    let unit = Unit::StorageFilesBytes;
                    events.push(self.event(org.as_str(), unit, Subject::Files, bytes, now));
                }
                Ok((org, Err(error))) => {
                    tracing::warn!(org = org.as_str(), %error, "usage files size unread");
                }
                Err(error) => tracing::error!(%error, "usage files read did not finish"),
            }
        }
    }

    /// The listed tables and outputs with no sample in the hours the fold would fill.
    async fn idle_table_sizes(
        &self,
        listing: &Listing,
        latest: &BTreeMap<Key, Latest>,
        hour: Timestamp,
        now: Timestamp,
    ) -> Vec<StoredEvent> {
        let mut events = Vec::new();
        for one in &listing.subjects {
            let SizeSource::Iceberg(table) = &one.source else {
                continue;
            };
            let org = one.org.as_str();
            if latest
                .get(&key(org, one.unit(), &one.subject))
                .is_some_and(|last| last.time >= hour - FILL_HOURS)
            {
                continue;
            }
            match timed(self.lake.bytes(table)).await {
                Ok(bytes) => {
                    events.push(self.event(org, one.unit(), one.subject.clone(), bytes, now));
                }
                Err(error) => {
                    tracing::warn!(org, subject = %one.subject, %error, "usage table size unread");
                }
            }
        }
        events
    }

    /// A gauge at `now`, with the id of its org, unit, subject and hour (D3).
    fn event(
        &self,
        org: &str,
        unit: Unit,
        subject: Subject,
        value: u64,
        now: Timestamp,
    ) -> StoredEvent {
        let org = stair_usage::OrgId::new(org);
        StoredEvent {
            event_id: storage_id(&org, unit, &subject, now),
            org,
            unit,
            kind: Kind::Absolute { time: now },
            value,
            classes: None,
            subject: Some(subject),
            producer: self.instance.as_uuid().to_string(),
            received_at: now,
        }
    }
}

async fn timed<T>(read: impl Future<Output = Result<T, String>>) -> Result<T, String> {
    tokio::time::timeout(READ_TIMEOUT, read)
        .await
        .unwrap_or_else(|_| Err("timed out".to_owned()))
}

#[cfg(test)]
mod tests;
