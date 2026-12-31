// SPDX-License-Identifier: Apache-2.0
//! A usage service over in-memory stores, with a registered worker.

use std::sync::Arc;
use std::time::Duration;

use stair_catalog::{
    CatalogStoreBackend, Limits, OrgId, OrgRecord, OrgRecords, Reserved, SqlJobSpecStore,
    UsageStore, open_usage,
};
use stair_control::{ResourceGroup, ScopeId, WorkerId};
use stair_usage::{Clock, Timestamp};
use tonic::Request;

use super::UsageService;
use super::assign::RecentAssignments;
use crate::credentials::{CallerKind, OrgSetWriter};
use crate::registry::{HostAddress, WorkerRegistry};

struct Fixed(Timestamp);

impl Clock for Fixed {
    fn now(&self) -> Timestamp {
        self.0
    }
}

/// `2026-12-10T00:00:00Z`.
pub(super) fn now() -> Timestamp {
    Timestamp::from_timestamp(1_796_860_800, 0).expect("test time")
}

pub(super) struct Fixture {
    pub(super) service: UsageService,
    pub(super) usage: Arc<dyn UsageStore>,
    pub(super) records: Arc<SqlJobSpecStore>,
    pub(super) assignments: Arc<RecentAssignments>,
    pub(super) sets: OrgSetWriter,
    pub(super) worker: WorkerId,
    secret: String,
}

impl Fixture {
    /// Org records for `orgs`; no worker holds any of them.
    pub(super) async fn new(orgs: &[&str]) -> Self {
        let records = Arc::new(
            SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
                .await
                .expect("catalog"),
        );
        for org in orgs {
            let record = OrgRecord {
                org: OrgId::new((*org).to_owned()),
                creator: "tester".to_owned(),
                name: (*org).to_owned(),
                organization: None,
                app: None,
            };
            let limits = Limits {
                per_creator: None,
                ceiling: None,
            };
            let reserved = records
                .reserve(&record, &limits, None)
                .await
                .expect("reserve");
            assert_eq!(reserved, Reserved::Inserted);
        }
        let usage = open_usage(&CatalogStoreBackend::Mem, 1)
            .await
            .expect("usage");
        let registry = Arc::new(WorkerRegistry::new(Duration::from_secs(15)));
        let host = HostAddress::new("worker-0".to_owned(), 6700);
        let worker = registry
            .register(host, 4, ResourceGroup::new("default"), "0.1".to_owned())
            .worker_id();
        let secret = registry.issue_secret(worker).expect("registered");
        let (sets, reader) = OrgSetWriter::channel();
        let assignments = Arc::new(RecentAssignments::new(reader));
        let service = UsageService {
            store: Arc::clone(&usage),
            records: Arc::clone(&records) as Arc<dyn OrgRecords>,
            registry,
            assignments: Arc::clone(&assignments),
            clock: Arc::new(Fixed(now())),
        };
        Self {
            service,
            usage,
            records,
            assignments,
            sets,
            worker,
            secret,
        }
    }

    pub(super) fn hold(&mut self, scope: u32, org: &str) {
        self.sets
            .assign(self.worker, ScopeId::new(scope), OrgId::new(org.to_owned()));
    }

    pub(super) fn table_api<T>(&self, message: T) -> Request<T> {
        let mut request = Request::new(message);
        request.extensions_mut().insert(CallerKind::TableApi);
        request
    }

    pub(super) fn worker_call<T>(&self, message: T) -> Request<T> {
        let mut request = Request::new(message);
        request.extensions_mut().insert(CallerKind::Worker);
        let id = self.worker.get().to_string().parse().expect("ascii");
        let secret = self.secret.parse().expect("ascii");
        request.metadata_mut().insert("x-stair-worker-id", id);
        request
            .metadata_mut()
            .insert("x-stair-worker-secret", secret);
        request
    }
}
