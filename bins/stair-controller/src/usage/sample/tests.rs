// SPDX-License-Identifier: Apache-2.0
//! V13: the subject list and the hourly samples, over fake table records and statements.

use std::collections::{BTreeSet, HashMap};
use std::num::NonZeroU32;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use chrono::{DateTime, TimeDelta, Utc};
use stair_bridge::LakeTableRef;
use stair_bridge::table_sql::{Param, Statement};
use stair_catalog::{
    CatalogStoreBackend, ChangeId, DeclarationKey, DefinitionRow, DefinitionVersion, Dependent,
    Digest, JobSpecMutation, JobSpecStore, LabelRow, LabelSlot, LabelState, LrKind, Namespace,
    OrgDocuments, OrgId, OrgRecords, Parallelism, Pipeline, PipelineId, PipelineKind,
    ProvisionPhase, Reserve, RetiredView, SpecId, SpecRelation, SqlJobSpecStore, StairTable,
    StoredEvent, TableCatalog, TableDefinitionBody, TableId, TableIdentity, TableKind, TableLookup,
    TableReadError, TableSelection, TableState, TaskSpec, TaskSpecRecord, TopicName, UsageStore,
    Version, open_usage,
};
use stair_usage::{Clock, InstanceId, Kind, Subject, Timestamp, Unit, storage_id};
use uuid::Uuid;

use super::super::subjects::{Catalogs, ListedSubject, SizeSource};
use super::{LakeSizes, OrgServer, Sampler};
use crate::names::storage::{lake_table, org_database};

fn org(name: &str) -> OrgId {
    OrgId::new(name)
}

fn lr(n: u128) -> TableId {
    TableId(Uuid::from_u128(n))
}

fn table_subject(n: u128) -> Subject {
    Subject::Table(stair_usage::TableId(Uuid::from_u128(n)))
}

/// `2026-12-10T00:05:00Z` plus `hours`.
fn pass_time(hours: i64) -> Timestamp {
    Timestamp::from_timestamp(1_796_860_800, 0).expect("test time")
        + TimeDelta::minutes(5)
        + TimeDelta::hours(hours)
}

/// The table records of each org; `broken` orgs fail to read.
#[derive(Default)]
struct FakeTables {
    orgs: Mutex<HashMap<OrgId, Vec<(TableId, TableLookup)>>>,
    broken: Mutex<BTreeSet<OrgId>>,
}

impl FakeTables {
    fn add(&self, name: &str, n: u128, kind: TableKind, state: TableState) {
        let one = Version(NonZeroU32::MIN);
        let table = StairTable {
            identity: TableIdentity {
                table_id: lr(n),
                org: org(name),
                label: None,
                state,
                deprecated_by: None,
            },
            version: one,
            is_latest: true,
            committed_by: ChangeId(Uuid::nil()),
            committed_at: DateTime::<Utc>::MIN_UTC,
            definition: DefinitionRow {
                table_id: lr(n),
                version: DefinitionVersion(NonZeroU32::MIN),
                body: Vec::new(),
                body_digest: Digest([0; 32]),
                refs: Vec::new(),
                declaration: None,
            },
            body: TableDefinitionBody {
                v: 1,
                kind: kind as i32,
                producer: 0,
                isolation: 0,
                postgres_replica: false,
                physical: None,
                partition: None,
            },
            schema_version: None,
            schema: None,
        };
        let lookup = match state {
            TableState::Retired => TableLookup::Retired(table),
            TableState::Live => TableLookup::Published(table),
            TableState::Pending | TableState::Abandoned => TableLookup::Unpublished(table.identity),
        };
        let mut orgs = self.orgs.lock().unwrap();
        orgs.entry(org(name)).or_default().push((lr(n), lookup));
    }

    fn purge(&self, name: &str, n: u128) {
        let mut orgs = self.orgs.lock().unwrap();
        orgs.get_mut(&org(name))
            .unwrap()
            .retain(|(id, _)| *id != lr(n));
    }
}

#[async_trait]
impl TableCatalog for FakeTables {
    async fn table(
        &self,
        org: &OrgId,
        id: TableId,
        _: TableSelection,
    ) -> Result<TableLookup, TableReadError> {
        let orgs = self.orgs.lock().unwrap();
        let found = orgs
            .get(org)
            .into_iter()
            .flatten()
            .find(|(at, _)| *at == id);
        Ok(found.map_or(TableLookup::Absent, |(_, lookup)| lookup.clone()))
    }

    async fn dependents(&self, _: &OrgId, _: TableId) -> Result<Vec<Dependent>, TableReadError> {
        unreachable!("the subject list does not read dependents")
    }

    async fn org_labels(&self, org: &OrgId) -> Result<Vec<LabelRow>, TableReadError> {
        if self.broken.lock().unwrap().contains(org) {
            return Err(TableReadError::Decode("test"));
        }
        let orgs = self.orgs.lock().unwrap();
        let labels = orgs.get(org).into_iter().flatten().map(|(id, _)| LabelRow {
            slot: LabelSlot {
                namespace: "relations".to_owned(),
                label: id.0.simple().to_string(),
            },
            state: LabelState::Live {
                table_id: *id,
                kind: LrKind::Table,
                key: DeclarationKey(vec![0]),
            },
        });
        Ok(labels.collect())
    }
}

/// Records each statement; a database holds 100 bytes and an org's files 7.
#[derive(Default)]
struct FakeServer {
    asked: Mutex<Vec<(Option<OrgId>, Statement)>>,
    running: AtomicUsize,
    most_running: AtomicUsize,
}

#[async_trait]
impl OrgServer for FakeServer {
    async fn value(&self, org: Option<&OrgId>, statement: &Statement) -> Result<String, String> {
        self.asked
            .lock()
            .unwrap()
            .push((org.cloned(), statement.clone()));
        if org.is_some() {
            let running = self.running.fetch_add(1, Ordering::Relaxed) + 1;
            self.most_running.fetch_max(running, Ordering::Relaxed);
            tokio::task::yield_now().await;
            self.running.fetch_sub(1, Ordering::Relaxed);
            return Ok("7".to_owned());
        }
        let [Param::TextArray(databases)] = statement.params() else {
            return Err("unexpected binds".to_owned());
        };
        let sizes: HashMap<_, _> = databases.iter().map(|name| (name, 100)).collect();
        Ok(serde_json::to_string(&sizes).unwrap())
    }
}

/// Records each table loaded; every one holds 900 bytes.
#[derive(Default)]
struct FakeLake(Mutex<Vec<LakeTableRef>>);

#[async_trait]
impl LakeSizes for FakeLake {
    async fn bytes(&self, table: &LakeTableRef) -> Result<u64, String> {
        self.0.lock().unwrap().push(table.clone());
        Ok(900)
    }
}

struct SetClock(Mutex<Timestamp>);

impl Clock for SetClock {
    fn now(&self) -> Timestamp {
        *self.0.lock().unwrap()
    }
}

struct Fixture {
    sampler: Sampler,
    catalog: Arc<SqlJobSpecStore>,
    tables: Arc<FakeTables>,
    server: Arc<FakeServer>,
    lake: Arc<FakeLake>,
    usage: Arc<dyn UsageStore>,
    clock: Arc<SetClock>,
}

impl Fixture {
    /// `orgs` each have a stored document.
    async fn new(orgs: &[&str]) -> Self {
        let catalog = Arc::new(
            SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
                .await
                .expect("catalog"),
        );
        for name in orgs {
            let stored = catalog
                .put_org_document(&org(name), None, "{}", "tester")
                .await
                .expect("document");
            assert!(stored);
        }
        let usage = open_usage(&CatalogStoreBackend::Mem, 1)
            .await
            .expect("usage");
        let tables = Arc::new(FakeTables::default());
        let server = Arc::new(FakeServer::default());
        let lake = Arc::new(FakeLake::default());
        let clock = Arc::new(SetClock(Mutex::new(pass_time(0))));
        let sampler = Sampler {
            catalogs: Catalogs {
                documents: Arc::clone(&catalog) as Arc<dyn OrgDocuments>,
                records: Arc::clone(&catalog) as Arc<dyn OrgRecords>,
                tables: Arc::clone(&tables) as Arc<dyn TableCatalog>,
                jobs: Arc::clone(&catalog) as Arc<dyn JobSpecStore>,
                files: true,
            },
            server: Arc::clone(&server) as Arc<dyn OrgServer>,
            lake: Arc::clone(&lake) as Arc<dyn LakeSizes>,
            store: Arc::clone(&usage),
            clock: Arc::clone(&clock) as Arc<dyn Clock>,
            instance: InstanceId::random(),
        };
        Self {
            sampler,
            catalog,
            tables,
            server,
            lake,
            usage,
            clock,
        }
    }

    async fn pass(&self, hours: i64) {
        *self.clock.0.lock().unwrap() = pass_time(hours);
        self.sampler.run().await.expect("pass");
    }

    /// Every stored sample as `(org, unit, subject, value)`, oldest first.
    async fn samples(&self) -> Vec<(String, Unit, String, u64)> {
        self.usage
            .events_received(pass_time(-24), pass_time(24))
            .await
            .expect("events")
            .into_iter()
            .map(|event| {
                let subject = event.subject.expect("storage subject").to_string();
                (
                    event.org.as_str().to_owned(),
                    event.unit,
                    subject,
                    event.value,
                )
            })
            .collect()
    }

    async fn values(&self, name: &str, subject: &Subject) -> Vec<u64> {
        let subject = subject.to_string();
        self.samples()
            .await
            .into_iter()
            .filter(|sample| sample.0 == name && sample.2 == subject)
            .map(|sample| sample.3)
            .collect()
    }

    /// What the table's own task stores.
    async fn worker_sample(&self, name: &str, subject: Subject, hours: i64, value: u64) {
        let org = stair_usage::OrgId::new(name);
        let at = pass_time(hours);
        let event = StoredEvent {
            event_id: storage_id(&org, Unit::StorageLakeBytes, &subject, at),
            org,
            unit: Unit::StorageLakeBytes,
            kind: Kind::Absolute { time: at },
            value,
            classes: None,
            subject: Some(subject),
            producer: "worker".to_owned(),
            received_at: at,
        };
        self.usage.insert_events(&[event]).await.expect("insert");
    }

    async fn apply(&self, name: &str, mutation: JobSpecMutation) -> Option<PipelineId> {
        self.catalog
            .apply(Namespace::Org(org(name)), None, mutation)
            .await
            .expect("apply")
            .reserved
    }

    async fn pipeline(
        &self,
        name: &str,
        id: PipelineId,
        kind: PipelineKind,
        specs: Vec<TaskSpecRecord>,
    ) {
        let pipeline = Pipeline {
            pipeline_id: id,
            org_id: org(name),
            kind,
            phase: ProvisionPhase::Provisioning,
            parallelism: Parallelism::Singleton,
        };
        self.apply(name, JobSpecMutation::CreatePipeline { pipeline, specs })
            .await;
    }

    /// The table's pipeline with `generations` CDC mirrors.
    async fn mirrors(&self, name: &str, table: u128, generations: u32) {
        let reserve = JobSpecMutation::ReservePipelineIds(Reserve::Table(lr(table)));
        let id = self.apply(name, reserve).await.expect("reserved");
        let specs = (0..generations)
            .map(|generation| mirror(id, generation, table))
            .collect();
        self.pipeline(name, id, PipelineKind::Materialize, specs)
            .await;
    }
}

fn spec(
    pipeline: PipelineId,
    n: u32,
    key: &str,
    body: TaskSpec,
    input: Option<String>,
) -> TaskSpecRecord {
    TaskSpecRecord {
        spec_id: SpecId::new(pipeline.get() * 100 + n),
        pipeline_id: pipeline,
        spec_key: key.to_owned(),
        body,
        parallelism: None,
        input,
    }
}

fn mirror(pipeline: PipelineId, generation: u32, table: u128) -> TaskSpecRecord {
    let body = TaskSpec::Materialize {
        stream: TopicName::new(format!("cdc-g{generation}")),
        table_id: lr(table),
        definition_version: 1,
        relation: SpecRelation {
            schema: "public".to_owned(),
            table: "orders".to_owned(),
        },
    };
    let key = format!("mirror-g{generation}");
    spec(pipeline, generation + 1, &key, body, None)
}

#[tokio::test]
async fn usage_sample_lists_live_and_retired_tables_and_outputs_and_marks_mirrors() {
    let fx = Fixture::new(&["acme"]).await;
    fx.tables.add("acme", 1, TableKind::Lake, TableState::Live);
    fx.tables
        .add("acme", 2, TableKind::Lake, TableState::Retired);
    fx.tables
        .add("acme", 3, TableKind::Lake, TableState::Pending);
    fx.tables
        .add("acme", 4, TableKind::Operational, TableState::Live);
    // Two generations of one table's mirror.
    fx.mirrors("acme", 4, 2).await;
    let input = serde_json::json!({
        "document": "d",
        "work": [{"kind": "pipeline", "name": "p", "refresh": {"every": "1h"},
                  "views": [{"name": "Daily", "columns": [], "query": "select 1"}]}],
        "sources": {"Daily": {"View": {"table": {"namespace": "ns", "table": "v_daily"}}}},
        "writer": {"user": "w", "secret": "w"},
        "table_api": {"user": "a", "secret": "a"},
        "lake_writer_secret": null,
    });
    let id = PipelineId::new(50);
    let batch = spec(id, 1, "batch", TaskSpec::Batch, Some(input.to_string()));
    fx.pipeline("acme", id, PipelineKind::Batch, vec![batch])
        .await;
    let output = |table: &str| LakeTableRef {
        namespace: "ns".to_owned(),
        table: table.to_owned(),
    };
    let retired = RetiredView {
        name: "old".to_owned(),
        authored: "Old".to_owned(),
        table: output("v_old"),
    };
    fx.catalog
        .retire_views(&org("acme"), &[retired])
        .await
        .expect("retire");

    let listing = fx.sampler.catalogs.list().await.expect("list");

    let listed = |subject, source| ListedSubject {
        org: org("acme"),
        subject,
        source,
    };
    let lake = |n| {
        listed(
            table_subject(n),
            SizeSource::Iceberg(lake_table(&org("acme"), lr(n))),
        )
    };
    let named = |name: &str, table| {
        let label = stair_usage::OutputLabel(name.to_owned());
        listed(Subject::Output(label), SizeSource::Iceberg(output(table)))
    };
    assert_eq!(
        listing.subjects,
        [
            listed(Subject::Database, SizeSource::Database),
            listed(Subject::Files, SizeSource::Files),
            lake(1),
            lake(2),
            listed(table_subject(4), SizeSource::Mirror),
            named("Daily", "v_daily"),
            named("Old", "v_old"),
        ]
    );
    assert!(listing.unread.is_empty());
}

#[tokio::test]
async fn usage_sample_one_query_covers_every_database_and_files_counts_current_versions() {
    let names: Vec<String> = (0..20).map(|n| format!("org{n:02}")).collect();
    let fx = Fixture::new(&names.iter().map(String::as_str).collect::<Vec<_>>()).await;

    fx.pass(0).await;
    // The same hour again: the same ids, so nothing is added.
    fx.pass(0).await;

    let asked = fx.server.asked.lock().unwrap().clone();
    let operational: Vec<_> = asked.iter().filter(|(org, _)| org.is_none()).collect();
    assert_eq!(operational.len(), 2, "one query per pass");
    assert!(operational[0].1.sql().contains("pg_database_size"));
    let databases: Vec<String> = names.iter().map(|name| org_database(&org(name))).collect();
    let [Param::TextArray(bound)] = operational[0].1.params() else {
        panic!("one array bind");
    };
    assert_eq!(BTreeSet::from_iter(bound), BTreeSet::from_iter(&databases));
    let files = asked
        .iter()
        .filter_map(|(org, sql)| org.as_ref().map(|_| sql));
    for statement in files {
        assert!(
            statement
                .sql()
                .contains("WHERE archived_at IS NULL AND NOT is_delete_marker")
        );
    }
    assert_eq!(fx.server.most_running.load(Ordering::Relaxed), 8);

    let samples = fx.samples().await;
    assert_eq!(samples.len(), 40);
    for name in &names {
        assert_eq!(fx.values(name, &Subject::Database).await, [100]);
        assert_eq!(fx.values(name, &Subject::Files).await, [7]);
    }
    assert!(samples.iter().all(|(_, unit, subject, _)| matches!(
        (unit, subject.as_str()),
        (Unit::StorageOperationalBytes, "database") | (Unit::StorageFilesBytes, "files")
    )));
}

#[tokio::test]
async fn usage_sample_a_table_with_three_missing_hours_is_loaded_on_the_fourth() {
    let fx = Fixture::new(&["acme"]).await;
    fx.tables.add("acme", 1, TableKind::Lake, TableState::Live);
    fx.tables
        .add("acme", 4, TableKind::Operational, TableState::Live);
    fx.mirrors("acme", 4, 1).await;
    fx.worker_sample("acme", table_subject(1), 0, 50).await;

    for hours in 1..=3 {
        fx.pass(hours).await;
    }
    assert!(fx.lake.0.lock().unwrap().is_empty());
    fx.pass(4).await;
    fx.pass(5).await;

    // The mirror has no sample at all and is never loaded.
    assert_eq!(
        *fx.lake.0.lock().unwrap(),
        [lake_table(&org("acme"), lr(1))]
    );
    assert_eq!(fx.values("acme", &table_subject(1)).await, [50, 900]);
    assert!(fx.values("acme", &table_subject(4)).await.is_empty());
}

#[tokio::test]
async fn usage_sample_a_purged_table_and_a_dropped_org_each_get_one_zero() {
    let fx = Fixture::new(&["acme", "gone"]).await;
    fx.tables
        .add("acme", 1, TableKind::Lake, TableState::Retired);
    fx.worker_sample("acme", table_subject(1), 0, 50).await;
    fx.pass(0).await;

    fx.tables.purge("acme", 1);
    fx.catalog
        .delete_org_document(&org("gone"))
        .await
        .expect("drop");
    fx.pass(1).await;
    fx.pass(2).await;

    assert_eq!(fx.values("acme", &table_subject(1)).await, [50, 0]);
    assert_eq!(fx.values("gone", &Subject::Database).await, [100, 0]);
    assert_eq!(fx.values("gone", &Subject::Files).await, [7, 0]);
    assert_eq!(fx.values("acme", &Subject::Database).await, [100, 100, 100]);
}

#[tokio::test]
async fn usage_sample_an_org_whose_records_cannot_be_read_is_not_zeroed() {
    let fx = Fixture::new(&["acme"]).await;
    fx.tables.add("acme", 1, TableKind::Lake, TableState::Live);
    fx.worker_sample("acme", table_subject(1), 0, 50).await;
    fx.tables.broken.lock().unwrap().insert(org("acme"));

    fx.pass(1).await;

    assert_eq!(fx.values("acme", &table_subject(1)).await, [50]);
}
