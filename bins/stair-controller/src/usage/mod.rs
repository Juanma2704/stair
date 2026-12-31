// SPDX-License-Identifier: Apache-2.0
//! Usage metering in the controller (P20.1): ingest, read and the hourly job, inside one serving
//! generation.

mod assign;
mod close;
mod export;
mod fold;
mod ingest;
mod read;
mod sample;
mod subjects;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use stair_catalog::{JobSpecStore, OrgDocuments, OrgRecords, TableCatalog, UsageError, UsageStore};
use stair_rt::{CancellationToken, ServiceTask};
use stair_usage::{Clock, OrgId, SystemClock, Timestamp};
use tokio::sync::watch;
use tonic::Status;

use crate::config::OrgDbAdmin;
use crate::credentials::OrgSets;
use crate::registry::WorkerRegistry;
use assign::RecentAssignments;
pub(crate) use export::OrgReadPool;
pub use export::{ExportError, OrgRead, UsageExport};
use fold::{HOUR, HourlyFold, hour_of};
use sample::Sampler;
use subjects::Catalogs;

const ASSIGNMENTS_TASK: &str = "usage-assignments";
const HOURLY_TASK: &str = "usage-hourly";
/// How long after each hour starts the job runs (PD14).
const PAST_THE_HOUR: chrono::TimeDelta = chrono::TimeDelta::minutes(5);

/// The `ReportUsage` and `GetUsage` handlers.
pub(crate) struct UsageService {
    store: Arc<dyn UsageStore>,
    records: Arc<dyn OrgRecords>,
    registry: Arc<WorkerRegistry>,
    assignments: Arc<RecentAssignments>,
    clock: Arc<dyn Clock>,
}

/// What a serving generation gives the usage handlers and jobs.
pub(crate) struct Stores {
    pub(crate) usage: Arc<dyn UsageStore>,
    pub(crate) records: Arc<dyn OrgRecords>,
    pub(crate) documents: Arc<dyn OrgDocuments>,
    pub(crate) tables: Arc<dyn TableCatalog>,
    pub(crate) jobs: Arc<dyn JobSpecStore>,
    /// `None` without an org Postgres: nothing is sampled, the fold still runs.
    pub(crate) org_db: Option<OrgDbAdmin>,
    pub(crate) files: bool,
    /// Already started, or `None` in the open edition.
    pub(crate) export: Option<Arc<dyn UsageExport>>,
}

/// The handlers, the task that remembers which orgs each worker served, and the hourly job.
pub(crate) fn start(
    stores: Stores,
    registry: Arc<WorkerRegistry>,
    org_sets: watch::Receiver<OrgSets>,
    parent: &CancellationToken,
) -> (UsageService, [ServiceTask; 2]) {
    let assignments = Arc::new(RecentAssignments::new(org_sets.clone()));
    let follow = ServiceTask::spawn_child(ASSIGNMENTS_TASK, parent, {
        let assignments = Arc::clone(&assignments);
        move |token| async move {
            tokio::select! {
                () = token.cancelled() => {}
                () = assignments.follow(org_sets, &SystemClock) => {}
            }
        }
    });
    let service = UsageService {
        store: Arc::clone(&stores.usage),
        records: Arc::clone(&stores.records),
        registry,
        assignments,
        clock: Arc::new(SystemClock),
    };
    let mut job = HourlyJob::new(stores);
    let hourly = ServiceTask::spawn_child(HOURLY_TASK, parent, move |token| async move {
        loop {
            tokio::select! {
                () = token.cancelled() => break,
                () = tokio::time::sleep(until_next_run(SystemClock.now())) => {}
            }
            tokio::select! {
                () = token.cancelled() => break,
                () = job.run() => {}
            }
        }
    });
    (service, [follow, hourly])
}

/// Samples storage, then closes and folds. A failure is logged and the next hour tries again.
struct HourlyJob {
    sampler: Option<Sampler>,
    catalogs: Catalogs,
    records: Arc<dyn OrgRecords>,
    fold: HourlyFold,
}

impl HourlyJob {
    fn new(stores: Stores) -> Self {
        let catalogs = || Catalogs {
            documents: Arc::clone(&stores.documents),
            records: Arc::clone(&stores.records),
            tables: Arc::clone(&stores.tables),
            jobs: Arc::clone(&stores.jobs),
            files: stores.files,
        };
        let sampler = stores
            .org_db
            .clone()
            .map(|pg| Sampler::new(catalogs(), pg, Arc::clone(&stores.usage)));
        Self {
            sampler,
            catalogs: catalogs(),
            records: Arc::clone(&stores.records),
            fold: HourlyFold::new(stores.usage, stores.export),
        }
    }

    async fn run(&mut self) {
        if let Some(sampler) = &self.sampler
            && let Err(error) = sampler.run().await
        {
            tracing::warn!(%error, "usage sample failed");
        }
        // Without the list a mirror would be billed, so the fold waits for it.
        let listing = match self.catalogs.list().await {
            Ok(listing) => listing,
            Err(error) => {
                tracing::warn!(%error, "usage fold skipped: subjects unread");
                return;
            }
        };
        let orgs: BTreeSet<OrgId> = match self.records.all().await {
            Ok(records) => records
                .iter()
                .map(|record| OrgId::new(record.org.as_str()))
                .collect(),
            Err(error) => {
                tracing::warn!(%error, "usage fold skipped: org records unread");
                return;
            }
        };
        if let Err(error) = self.fold.run(&listing, orgs, SystemClock.now()).await {
            tracing::warn!(%error, "usage fold failed");
        }
    }
}

/// Until the next five past an hour.
fn until_next_run(now: Timestamp) -> Duration {
    let this_hour = hour_of(now) + PAST_THE_HOUR;
    let next = if now < this_hour {
        this_hour
    } else {
        this_hour + HOUR
    };
    (next - now).to_std().unwrap_or_default()
}

/// A store failure, without its wording: a newer generation is retryable, the rest are ours.
fn store_failure(error: &UsageError) -> Status {
    if matches!(error, UsageError::Fenced) {
        return Status::unavailable("catalog ownership lost");
    }
    tracing::error!(%error, "usage store failed");
    Status::internal("usage store failure")
}

#[cfg(test)]
mod test_support;
