// SPDX-License-Identifier: Apache-2.0
use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableIdent};
use serde_json::json;
use stair_bridge::{CatalogName, ColumnName};
use stair_bridge::{
    ClaimError, ClaimRequest, Commit, CommitError, Committed, Ddl, DiscoveredColumn, FakeStore,
    IcebergAuth, IcebergConfig, InjectedFault, KeyEntry, KeyIndexWrite, LogicalColumn, ObjectName,
    ProgressStore, S3Storage, State, WriteError,
};
use stair_codec::{Cell, LakeColumn, LakeType, LayoutSpec, Revision, TableId, Value};
use stair_log::{AppendError, LogAppend, LogRecord, MemLog, Position, RecordStream, SavedRow};

use super::*;

const ARRIVED_US: i64 = 1_700_000_000_000_000;
const WRITER: &str = "org_writer";
const WAIT: Duration = Duration::from_secs(20);

// ---- ported from the Postgres pump: log stops and the org database config ----

#[test]
fn a_foreign_position_is_permanent_and_names_the_stream() {
    let err = log_stop(LogError::ForeignPosition, &StreamId::new("stair.t.lake.1"));

    assert_eq!(err.to_string(), "stream instance changed");
    assert_eq!(err.retry_hint, RetryHint::Permanent);
    assert_eq!(err.object_name, "stair.t.lake.1");
    assert!(err.stops_task());
}

#[test]
fn lost_object_is_permanent_and_names_stream_seq_and_key() {
    let lost = LogError::ObjectLost {
        first_seq: 14871,
        key: "p/i/s/9".to_owned(),
    };
    let err = log_stop(lost, &StreamId::new("stair.t.lake.1"));

    assert_eq!(err.to_string(), "log object lost at seq 14871 key p/i/s/9");
    assert_eq!(err.retry_hint, RetryHint::Permanent);
    assert!(err.stops_task());
}

#[test]
fn lost_object_near_misses_stay_retryable() {
    let stream = StreamId::new("stair.t.lake.1");
    for near in [
        LogError::Unavailable("object store".to_owned()),
        LogError::TailLost,
    ] {
        assert_eq!(log_stop(near, &stream).retry_hint, RetryHint::Retryable);
    }
}

fn cid(n: u32) -> ColumnId {
    ColumnId::new(n).expect("column id")
}

fn layout() -> LakeLayout {
    let rev = Revision::new(1).expect("revision");
    let column = |id, ty| LakeColumn {
        id: cid(id),
        ty,
        nullable: true,
        added_in: rev,
        dropped_in: None,
    };
    LakeLayout::new(LayoutSpec {
        table: TableId([7; 16]),
        revision: rev,
        stream: stair_codec::StreamKind::TableApi,
        columns: vec![
            column(1, LakeType::Varchar),
            column(2, LakeType::Bigint),
            column(3, LakeType::Timestamptz),
        ],
        key: Vec::new(),
        record_id_inputs: vec![cid(1)],
    })
    .expect("layout")
}

fn config_blob(extra: &[(&str, serde_json::Value)]) -> serde_json::Value {
    let mut blob = json!({
        "layout": serde_json::to_value(layout()).expect("layout json"),
        "table": {"namespace": "ns", "table": "t_1"},
        "partition": null,
        "catalog_secret": {"Named": "lake-writer"},
        "user": WRITER,
        "password": {"Named": WRITER},
        "database": "org_db",
        "schema": "org_lake",
        "org": "acme",
        "subject": "table:00000000-0000-0000-0000-000000000001",
    });
    for (key, value) in extra {
        blob[*key] = value.clone();
    }
    blob
}

fn materialize_config(partition: Option<u32>) -> MaterializeConfig {
    serde_json::from_value(config_blob(&[("partition", json!(partition))])).expect("config")
}

fn endpoint() -> OrgDbEndpoint {
    OrgDbEndpoint {
        host: "db.example".to_owned(),
        port: 6432,
        ssl_mode: SslMode::default(),
    }
}

#[tokio::test]
async fn lake_config_org_pg_config_is_the_writer_role_on_the_org_database_and_endpoint() {
    let root = std::env::temp_dir().join(format!("lake_config_pg_{}", std::process::id()));
    std::fs::create_dir_all(&root).expect("secret root");
    std::fs::write(root.join(WRITER), "pw\n").expect("secret file");

    let credentials = crate::control_fake::idle_client();
    let pg = org_pg_config(
        &materialize_config(None),
        &endpoint(),
        &credentials,
        &SecretSource::with_root(&root),
    )
    .await;
    let mut missing = materialize_config(None);
    missing.password = SecretRef::named("no_such_writer");
    let missing = org_pg_config(
        &missing,
        &endpoint(),
        &credentials,
        &SecretSource::with_root(&root),
    )
    .await;
    std::fs::remove_dir_all(&root).expect("remove secret root");

    let pg = pg.expect("config");
    assert_eq!(
        (
            pg.host.as_str(),
            pg.port,
            pg.user.as_str(),
            pg.database.as_str()
        ),
        ("db.example", 6432, WRITER, "org_db")
    );
    assert_eq!(pg.schema.as_str(), "org_lake");
    assert!(
        missing.is_err(),
        "an unreadable writer secret is a task error"
    );
}

// ---- V22: the config blob ----

#[test]
fn lake_config_a_stale_blob_with_binding_or_cadence_fails_decode() {
    for stale in [
        ("binding", json!({"relation": "orders", "columns": []})),
        ("cadence", json!({"commit_interval": 1, "commit_every": 1})),
    ] {
        let err =
            serde_json::from_value::<MaterializeConfig>(config_blob(std::slice::from_ref(&stale)))
                .err()
                .unwrap_or_else(|| panic!("{} must fail decode", stale.0));
        assert!(err.to_string().contains(stale.0), "{err}");
    }
}

#[test]
fn lake_config_the_new_shape_decodes_and_a_null_partition_is_unpartitioned() {
    let config = materialize_config(None);
    assert_eq!(config.partition, None);
    assert_eq!(config.table.namespace, "ns");
    assert_eq!(materialize_config(Some(3)).partition, Some(3));
}

#[test]
fn lake_config_catalog_connection_comes_from_the_environment_and_the_writer_secret() {
    let env: HashMap<&str, &str> = HashMap::from([
        ("STAIR_ICEBERG_URI", "http://lakekeeper:8181/catalog/"),
        ("STAIR_ICEBERG_S3_ENDPOINT", "http://s3:4566"),
    ]);
    let lookup = |key: &'static str| Ok(env.get(key).map(|v| (*v).to_owned()));

    let secret = SecretRef::named("lake-writer");
    let config = catalog_config(Some(&secret), lookup).expect("catalog config");
    let missing = catalog_config(Some(&secret), |_| Ok(None));

    assert_eq!(config.uri, "http://lakekeeper:8181/catalog");
    assert_eq!(config.warehouse, DEFAULT_WAREHOUSE);
    assert!(matches!(config.auth, IcebergAuth::OAuth2 { .. }));
    assert!(config.storage.path_style);
    assert!(missing.is_err(), "no URI is a task error");
}

#[test]
fn lake_auth_no_secret_is_anonymous_and_never_reads_scope_or_oauth2_uri() {
    let asked = std::cell::RefCell::new(Vec::new());
    let lookup = |key: &'static str| {
        asked.borrow_mut().push(key);
        Ok((key == "STAIR_ICEBERG_URI").then(|| "http://lakekeeper:8181/catalog".to_owned()))
    };

    let config = catalog_config(None, lookup).expect("catalog config");

    assert!(matches!(config.auth, IcebergAuth::Anonymous));
    let asked = asked.borrow();
    assert!(!asked.contains(&"STAIR_ICEBERG_SCOPE"), "{asked:?}");
    assert!(
        !asked.contains(&"STAIR_ICEBERG_OAUTH2_SERVER_URI"),
        "{asked:?}"
    );
}

#[test]
fn lake_auth_the_catalog_secret_decodes_null_missing_named_and_refuses_literal() {
    let decode = |blob: serde_json::Value| serde_json::from_value::<MaterializeConfig>(blob);
    assert!(
        decode(config_blob(&[("catalog_secret", json!(null))]))
            .unwrap()
            .catalog_secret
            .is_none()
    );
    let mut missing = config_blob(&[]);
    missing
        .as_object_mut()
        .expect("object")
        .remove("catalog_secret");
    assert!(decode(missing).unwrap().catalog_secret.is_none());
    assert!(decode(config_blob(&[])).unwrap().catalog_secret.is_some());
    assert!(decode(config_blob(&[("catalog_secret", json!({"Literal": "x"}))])).is_err());
    assert!(decode(config_blob(&[("bogus", json!(1))])).is_err());
}

// ---- the pump rig: MemLog, FakeStore and the fork's in-memory catalog on local files ----

/// A `FakeStore` the test can read while the pump owns a handle to it.
#[derive(Clone)]
struct Shared(Arc<tokio::sync::Mutex<FakeStore>>);

impl Ddl for Shared {
    fn discover(
        &mut self,
        table: &ObjectName,
    ) -> impl Future<Output = Result<Option<Vec<DiscoveredColumn>>, WriteError>> + Send {
        let (inner, table) = (Arc::clone(&self.0), table.clone());
        async move { inner.lock().await.discover(&table).await }
    }

    fn create_table(
        &mut self,
        table: &ObjectName,
        columns: &[LogicalColumn],
        key: &[ColumnName],
    ) -> impl Future<Output = Result<(), WriteError>> + Send {
        let inner = Arc::clone(&self.0);
        async move { inner.lock().await.create_table(table, columns, key).await }
    }

    fn apply_columns(
        &mut self,
        table: &ObjectName,
        added: &[LogicalColumn],
        widened: &[LogicalColumn],
    ) -> impl Future<Output = Result<(), WriteError>> + Send {
        let inner = Arc::clone(&self.0);
        async move {
            inner
                .lock()
                .await
                .apply_columns(table, added, widened)
                .await
        }
    }
}

impl Store for Shared {
    fn commit(
        &mut self,
        commit: &Commit<'_>,
    ) -> impl Future<Output = Result<Committed, CommitError>> + Send {
        let inner = Arc::clone(&self.0);
        async move { inner.lock().await.commit(commit).await }
    }
}

impl ProgressStore for Shared {
    fn claim(
        &mut self,
        req: &ClaimRequest,
    ) -> impl Future<Output = Result<State, ClaimError>> + Send {
        let inner = Arc::clone(&self.0);
        async move { inner.lock().await.claim(req).await }
    }

    async fn claim_detector(
        &mut self,
        _writer: &str,
        requests: Vec<ClaimRequest>,
    ) -> Result<Vec<State>, ClaimError> {
        let mut states = Vec::with_capacity(requests.len());
        for request in &requests {
            states.push(self.claim(request).await?);
        }
        Ok(states)
    }
}

impl KeyIndexStore for Shared {
    fn key_head(
        &mut self,
        table: [u8; 16],
    ) -> impl Future<Output = Result<Option<i64>, WriteError>> + Send {
        let inner = Arc::clone(&self.0);
        async move { inner.lock().await.key_head(table).await }
    }

    fn key_lookup(
        &mut self,
        table: [u8; 16],
        keys: &[&[u8]],
    ) -> impl Future<Output = Result<Vec<KeyEntry>, WriteError>> + Send {
        let inner = Arc::clone(&self.0);
        let keys: Vec<Vec<u8>> = keys.iter().map(|k| k.to_vec()).collect();
        async move {
            let keys: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
            inner.lock().await.key_lookup(table, &keys).await
        }
    }

    fn commit_key_index(
        &mut self,
        progress: &Progress,
        write: &KeyIndexWrite<'_>,
    ) -> impl Future<Output = Result<(), CommitError>> + Send {
        let inner = Arc::clone(&self.0);
        async move { inner.lock().await.commit_key_index(progress, write).await }
    }
}

/// `MemLog` with `chained() == false`, as a Kafka log is: a hole in the stream
/// reaches the pump's own contiguity check instead of `read_checked`. Counts progress reports
/// and answers them as its `ProgressReports` says; counts the records its readers take.
struct Unchained(
    MemLog,
    ProgressReports,
    std::sync::atomic::AtomicUsize,
    Arc<std::sync::atomic::AtomicUsize>,
);

/// How `Unchained::report_progress` answers.
#[derive(Clone, Copy)]
enum ProgressReports {
    Forward,
    /// Never returns.
    Block,
    Fail,
}

#[async_trait]
impl LogRead for Unchained {
    async fn read(
        &self,
        stream: &StreamId,
        partition: Partition,
        from: ReadFrom,
    ) -> Result<RecordStream, LogError> {
        let taken = Arc::clone(&self.3);
        let records = self.0.read(stream, partition, from).await?;
        Ok(records
            .inspect(move |_| {
                taken.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            })
            .boxed())
    }

    async fn start_positions(
        &self,
        stream: &StreamId,
    ) -> Result<Vec<(Partition, Position)>, LogError> {
        self.0.start_positions(stream).await
    }

    async fn end_positions(
        &self,
        stream: &StreamId,
    ) -> Result<Vec<(Partition, Position)>, LogError> {
        self.0.end_positions(stream).await
    }

    async fn report_progress(
        &self,
        consumer: &ConsumerId,
        stream: &StreamId,
        partition: Partition,
        boundary: &Position,
    ) -> Result<(), LogError> {
        self.2.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        match self.1 {
            ProgressReports::Forward => {
                self.0
                    .report_progress(consumer, stream, partition, boundary)
                    .await
            }
            ProgressReports::Block => std::future::pending().await,
            ProgressReports::Fail => Err(LogError::Unavailable("refused".to_owned())),
        }
    }

    fn chained(&self) -> bool {
        false
    }
}

#[async_trait]
impl SavedRows for Unchained {
    async fn saved_rows(&self, table: [u8; 16]) -> Result<Vec<SavedRow>, LogError> {
        self.0.saved_rows(table).await
    }

    async fn append_saved(
        &self,
        stream: &StreamId,
        records: &[LogRecord],
        ids: &[i64],
    ) -> Result<Position, AppendError> {
        self.0.append_saved(stream, records, ids).await
    }

    async fn refuse_saved(&self, id: i64, reason: &str) -> Result<(), LogError> {
        self.0.refuse_saved(id, reason).await
    }
}

#[async_trait]
impl LogAdmin for Unchained {
    async fn trim_before(
        &self,
        stream: &StreamId,
        partition: Partition,
        boundary: &Position,
    ) -> Result<Position, LogError> {
        self.0.trim_before(stream, partition, boundary).await
    }
}

/// The rig's memory catalog with every `update_table` held until the test lets one through.
#[derive(Debug)]
struct Gated {
    inner: Arc<dyn Catalog>,
    open: tokio::sync::Semaphore,
    /// `update_table` calls that have started.
    started: std::sync::atomic::AtomicUsize,
    in_flight: std::sync::atomic::AtomicUsize,
    most_in_flight: std::sync::atomic::AtomicUsize,
}

impl Gated {
    /// Lets `commits` more catalog commits through.
    fn release(&self, commits: usize) {
        self.open.add_permits(commits);
    }

    fn started(&self) -> usize {
        self.started.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[async_trait]
impl Catalog for Gated {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        self.inner.list_namespaces(parent).await
    }
    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<iceberg::Namespace> {
        self.inner.create_namespace(namespace, properties).await
    }
    async fn get_namespace(
        &self,
        namespace: &NamespaceIdent,
    ) -> iceberg::Result<iceberg::Namespace> {
        self.inner.get_namespace(namespace).await
    }
    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> iceberg::Result<bool> {
        self.inner.namespace_exists(namespace).await
    }
    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        self.inner.update_namespace(namespace, properties).await
    }
    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<()> {
        self.inner.drop_namespace(namespace).await
    }
    async fn list_tables(&self, namespace: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        self.inner.list_tables(namespace).await
    }
    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> iceberg::Result<Table> {
        self.inner.create_table(namespace, creation).await
    }
    async fn load_table(&self, table: &TableIdent) -> iceberg::Result<Table> {
        self.inner.load_table(table).await
    }
    async fn drop_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        self.inner.drop_table(table).await
    }
    async fn purge_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        self.inner.purge_table(table).await
    }
    async fn table_exists(&self, table: &TableIdent) -> iceberg::Result<bool> {
        self.inner.table_exists(table).await
    }
    async fn rename_table(&self, from: &TableIdent, to: &TableIdent) -> iceberg::Result<()> {
        self.inner.rename_table(from, to).await
    }
    async fn register_table(&self, table: &TableIdent, location: String) -> iceberg::Result<Table> {
        self.inner.register_table(table, location).await
    }
    async fn update_table(&self, commit: iceberg::TableCommit) -> iceberg::Result<Table> {
        use std::sync::atomic::Ordering::SeqCst;
        self.started.fetch_add(1, SeqCst);
        let now = self.in_flight.fetch_add(1, SeqCst) + 1;
        self.most_in_flight.fetch_max(now, SeqCst);
        self.open.acquire().await.expect("gate").forget();
        let landed = self.inner.update_table(commit).await;
        self.in_flight.fetch_sub(1, SeqCst);
        landed
    }
}

/// The metrics registry is process-wide. A test that reads it takes `alone`; every rig holds
/// `shared`, so no other rig commits (and counts) while a metrics test runs.
struct MetricsGate {
    /// Rigs inside, or -1 while one metrics test is.
    holders: std::sync::Mutex<isize>,
    changed: std::sync::Condvar,
}

static METRICS_GATE: MetricsGate = MetricsGate {
    holders: std::sync::Mutex::new(0),
    changed: std::sync::Condvar::new(),
};

struct GateHold(isize);

impl MetricsGate {
    fn enter(&self, delta: isize) -> GateHold {
        let mut holders = self.holders.lock().unwrap_or_else(|e| e.into_inner());
        while if delta < 0 {
            *holders != 0
        } else {
            *holders < 0
        } {
            holders = self
                .changed
                .wait(holders)
                .unwrap_or_else(|e| e.into_inner());
        }
        *holders += delta;
        GateHold(delta)
    }
}

impl Drop for GateHold {
    fn drop(&mut self) {
        *METRICS_GATE
            .holders
            .lock()
            .unwrap_or_else(|e| e.into_inner()) -= self.0;
        METRICS_GATE.changed.notify_all();
    }
}

struct Rig {
    _gate: Option<GateHold>,
    catalog: IcebergCatalog,
    inner: Arc<dyn Catalog>,
    log: Arc<Unchained>,
    stream: StreamId,
    store: Shared,
    dir: std::path::PathBuf,
    rt: Arc<CompactionRuntime>,
    layout: LakeLayout,
}

fn test_config() -> IcebergConfig {
    IcebergConfig::new(
        "http://127.0.0.1:1",
        "wh",
        CatalogName::new("test"),
        IcebergAuth::Anonymous,
        S3Storage {
            region: None,
            endpoint: None,
            path_style: false,
            credentials: None,
        },
    )
    .expect("config")
}

fn ident() -> TableIdent {
    TableIdent::from_strs(["ns", "t_1"]).expect("ident")
}

fn policy(interval_ms: u64, max_bytes: u64) -> CommitPolicy {
    CommitPolicy {
        interval: Duration::from_millis(interval_ms),
        max_bytes,
    }
}

impl Rig {
    async fn new(partitions: u32, tag: &str) -> Self {
        Self::build(partitions, tag, Some(METRICS_GATE.enter(1))).await
    }

    /// A rig for a test that holds the `GateHold` from `metrics_alone`.
    async fn alone(partitions: u32, tag: &str) -> Self {
        Self::build(partitions, tag, None).await
    }

    async fn build(partitions: u32, tag: &str, gate: Option<GateHold>) -> Self {
        let dir = std::env::temp_dir().join(format!("lake_pump_{}_{tag}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("warehouse dir");
        let memory = MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(LocalFsStorageFactory))
            .load(
                "memory",
                HashMap::from([(
                    MEMORY_CATALOG_WAREHOUSE.to_owned(),
                    format!("file://{}", dir.display()),
                )]),
            )
            .await
            .expect("memory catalog");
        let inner: Arc<dyn Catalog> = Arc::new(memory);
        inner
            .create_namespace(&NamespaceIdent::new("ns".to_owned()), HashMap::new())
            .await
            .expect("namespace");
        let catalog = IcebergCatalog::from_catalog(
            Arc::clone(&inner),
            &test_config(),
            &SecretSource::from_env(),
        )
        .expect("catalog");
        let log = Unchained(
            MemLog::new(partitions),
            ProgressReports::Forward,
            std::sync::atomic::AtomicUsize::new(0),
            Arc::default(),
        );
        let stream = log.0.create_stream("lake.orders");
        Self {
            _gate: gate,
            catalog,
            inner,
            log: Arc::new(log),
            stream,
            store: Shared(Arc::new(tokio::sync::Mutex::new(FakeStore::new()))),
            dir,
            rt: CompactionRuntime::new(1, 64 << 20, 1).expect("runtime"),
            layout: layout(),
        }
    }

    /// The same rig, with progress reports answered as `reports` says.
    fn reporting(mut self, reports: ProgressReports) -> Self {
        Arc::get_mut(&mut self.log).expect("log not shared yet").1 = reports;
        self
    }

    fn reports(&self) -> usize {
        self.log.2.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Records the pump's readers have taken from the log.
    fn taken(&self) -> usize {
        self.log.3.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// The same rig, its catalog commits held at a gate the test opens.
    fn gated(mut self) -> (Self, Arc<Gated>) {
        let gated = Arc::new(Gated {
            inner: Arc::clone(&self.inner),
            open: tokio::sync::Semaphore::new(0),
            started: std::sync::atomic::AtomicUsize::new(0),
            in_flight: std::sync::atomic::AtomicUsize::new(0),
            most_in_flight: std::sync::atomic::AtomicUsize::new(0),
        });
        self.catalog = IcebergCatalog::from_catalog(
            Arc::clone(&gated) as Arc<dyn Catalog>,
            &test_config(),
            &SecretSource::from_env(),
        )
        .expect("gated catalog");
        (self, gated)
    }

    /// The same rig over the keyed layout.
    fn keyed(mut self) -> Self {
        self.layout = keyed_layout();
        self
    }

    /// The same rig over a CDC mirror's layout.
    fn cdc(mut self) -> Self {
        self.layout = cdc_layout();
        self
    }

    fn task(&self, partitions: u32, partition: Option<u32>) -> MaterializeTask {
        let mut config = materialize_config(partition);
        config.layout = self.layout.clone();
        MaterializeTask {
            stream: self.stream.clone(),
            partitions: (0..partitions).map(Partition::new).collect(),
            config,
        }
    }

    fn start(&self, partitions: u32, partition: Option<u32>, policy: CommitPolicy) -> Running {
        self.start_serving(partitions, partition, policy, ServingSignal::detached())
    }

    fn start_serving(
        &self,
        partitions: u32,
        partition: Option<u32>,
        policy: CommitPolicy,
        serving: ServingSignal,
    ) -> Running {
        let cancel = CancellationToken::new();
        let handle = tokio::spawn(pump(
            Arc::clone(&self.log),
            self.store.clone(),
            self.catalog.clone(),
            Arc::clone(&self.rt),
            self.task(partitions, partition),
            policy,
            serving,
            cancel.clone(),
        ));
        Running { cancel, handle }
    }

    async fn append(&self, ids: &[&str]) -> Vec<Partition> {
        let layout = layout();
        let records: Vec<LogRecord> = ids.iter().map(|id| put(&layout, id)).collect();
        self.append_records(&records).await
    }

    async fn append_records(&self, records: &[LogRecord]) -> Vec<Partition> {
        self.log
            .0
            .append(&self.stream, records)
            .await
            .into_iter()
            .map(|appended| appended.expect("append").partition)
            .collect()
    }

    async fn table(&self) -> Option<Table> {
        self.inner.load_table(&ident()).await.ok()
    }

    async fn snapshots(&self) -> usize {
        self.table()
            .await
            .map_or(0, |table| table.metadata().snapshots().count())
    }

    async fn until_snapshots(&self, count: usize) {
        until(&format!("{count} snapshots"), || async {
            self.snapshots().await >= count
        })
        .await;
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

struct Running {
    cancel: CancellationToken,
    handle: tokio::task::JoinHandle<Result<(), TaskError>>,
}

impl Running {
    async fn stop(self) -> Result<(), TaskError> {
        self.cancel.cancel();
        self.handle.await.expect("pump task")
    }

    async fn failure(self) -> TaskError {
        tokio::time::timeout(WAIT, self.handle)
            .await
            .expect("the pump stops")
            .expect("pump task")
            .expect_err("the pump stops with an error")
    }
}

async fn until<F: Future<Output = bool>>(what: &str, mut probe: impl FnMut() -> F) {
    let deadline = tokio::time::Instant::now() + WAIT;
    while !probe().await {
        assert!(tokio::time::Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn put(layout: &LakeLayout, id: &str) -> LogRecord {
    let cells = vec![
        Cell {
            column: cid(1),
            value: Value::Varchar(id.to_owned()),
        },
        Cell {
            column: cid(2),
            value: Value::Bigint(5),
        },
        Cell {
            column: cid(3),
            value: Value::Timestamptz(ARRIVED_US),
        },
    ];
    let encoded = stair_codec::encode_put(layout, ARRIVED_US, cells).expect("encode");
    LogRecord {
        key: encoded.key,
        value: Some(encoded.value),
    }
}

fn summary_w(table: &Table) -> Watermark {
    Watermark::from_head(table).expect("head W")
}

async fn mirror_position(rig: &Rig, partition: i32) -> Option<StoredPosition> {
    let store = rig.store.0.lock().await;
    store
        .fence(WRITER, rig.stream.as_str(), partition)
        .and_then(|fence| fence.position)
}

// ---- V17: contiguity per partition ----

#[tokio::test(flavor = "multi_thread")]
async fn lake_pump_a_gap_in_a_first_record_after_a_commit_stops_permanent() {
    let rig = Rig::new(1, "gap").await;
    rig.append(&["a0"]).await;
    let first = rig.start(1, None, policy(100, 1 << 30));
    rig.until_snapshots(1).await;
    first.stop().await.expect("clean stop");

    // `W` now names the second record. Hide it: the next record read is not `W`.
    rig.append(&["a1", "a2"]).await;
    assert!(
        rig.log.0.inject_gap(&rig.stream, Partition::new(0)),
        "the log hides a record"
    );
    let err = rig.start(1, None, policy(100, 1 << 30)).failure().await;

    assert_eq!(err.retry_hint, RetryHint::Permanent, "{err}");
    assert!(err.to_string().contains("gap"), "{err}");
}

#[tokio::test(flavor = "multi_thread")]
async fn lake_pump_contiguous_first_records_on_every_partition_do_not_stop_it() {
    let rig = Rig::new(2, "contiguous").await;
    let running = rig.start(2, None, policy(100, 1 << 30));
    rig.append(&["a0", "a1", "a2", "a3"]).await;
    rig.until_snapshots(1).await;
    rig.append(&["b0", "b1", "b2", "b3"]).await;
    rig.until_snapshots(2).await;

    running.stop().await.expect("no stop but ours");
}

// ---- V18: commit policy ----

#[tokio::test(flavor = "multi_thread")]
async fn lake_pump_commits_after_the_interval_and_never_for_an_idle_table() {
    let rig = Rig::new(1, "interval").await;
    let running = rig.start(1, None, policy(300, 1 << 30));
    rig.append(&["a0"]).await;

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(rig.snapshots().await, 0, "no commit before the interval");
    rig.until_snapshots(1).await;
    let after_one = rig.snapshots().await;
    tokio::time::sleep(Duration::from_millis(1000)).await;
    assert_eq!(
        rig.snapshots().await,
        after_one,
        "an idle table commits nothing"
    );

    running.stop().await.expect("stop");
}

#[tokio::test(flavor = "multi_thread")]
async fn lake_pump_commits_at_max_bytes_and_not_one_byte_below() {
    let rig = Rig::new(1, "bytes").await;
    // One row is 1 (id) + 8 (n) + 8 (at) bytes: "a0" is two more.
    let row = 2 + 8 + 8;
    let below = rig.start(1, None, policy(60_000, row + 1));
    rig.append(&["a0"]).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(rig.snapshots().await, 0, "one byte below max_bytes waits");
    below.stop().await.expect("stop");

    let rig = Rig::new(1, "bytes_at").await;
    let at = rig.start(1, None, policy(60_000, row));
    rig.append(&["a0"]).await;
    rig.until_snapshots(1).await;
    at.stop().await.expect("stop");
}

// ---- V19: the mirror follows the commit ----

#[tokio::test(flavor = "multi_thread")]
async fn lake_pump_writes_the_mirror_only_after_the_iceberg_commit() {
    let rig = Rig::new(1, "mirror").await;
    let running = rig.start(1, None, policy(300, 1 << 30));
    rig.append(&["a0", "a1"]).await;

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        mirror_position(&rig, 0).await,
        None,
        "nothing committed yet"
    );
    rig.until_snapshots(1).await;
    until("the mirror", || async {
        mirror_position(&rig, 0).await.is_some()
    })
    .await;

    let w = summary_w(&rig.table().await.expect("table"));
    let stored = mirror_position(&rig, 0).await.expect("mirror");
    let head = w.position(Partition::new(0)).expect("W of partition 0");
    assert_eq!(stored, StoredPosition::from(head));
    running.stop().await.expect("stop");
}

#[tokio::test(flavor = "multi_thread")]
async fn lake_pump_a_stale_incarnation_fails_the_mirror_as_fenced() {
    let rig = Rig::new(1, "fenced").await;
    let running = rig.start(1, None, policy(100, 1 << 30));
    rig.append(&["a0"]).await;
    rig.until_snapshots(1).await;
    // A second claim bumps the incarnation; our next mirror write is stale.
    let claim = ClaimRequest {
        writer: WRITER.to_owned(),
        stream: rig.stream.as_str().to_owned(),
        partitions: vec![(0, None)],
    };
    rig.store.clone().claim(&claim).await.expect("second claim");
    rig.append(&["a1"]).await;

    let err = running.failure().await;
    assert!(err.to_string().contains("fenced"), "{err}");
    assert_eq!(err.retry_hint, RetryHint::Retryable);
}

// ---- WV12, WV13: advisory progress is off the commit path ----

#[tokio::test(flavor = "multi_thread")]
async fn lake_progress_a_report_that_never_returns_does_not_hold_the_next_commit() {
    let rig = Rig::new(1, "progress_block")
        .await
        .reporting(ProgressReports::Block);
    let running = rig.start(1, None, policy(100, 1 << 30));
    rig.append(&["a0"]).await;
    rig.until_snapshots(1).await;
    until("a report", || async { rig.reports() > 0 }).await;

    rig.append(&["a1"]).await;
    rig.until_snapshots(2).await;

    running
        .stop()
        .await
        .expect("stop ends the blocked report too");
}

#[tokio::test(flavor = "multi_thread")]
async fn lake_progress_a_failing_report_never_stops_the_task_or_the_mirror() {
    let rig = Rig::new(1, "progress_fail")
        .await
        .reporting(ProgressReports::Fail);
    let running = rig.start(1, None, policy(100, 1 << 30));
    rig.append(&["a0"]).await;
    rig.until_snapshots(1).await;
    rig.append(&["a1"]).await;
    rig.until_snapshots(2).await;
    until("a report", || async { rig.reports() > 0 }).await;

    let head = summary_w(&rig.table().await.expect("table"));
    until("the mirror at the head", || async {
        mirror_position(&rig, 0).await == head.position(Partition::new(0)).map(StoredPosition::from)
    })
    .await;
    running.stop().await.expect("the task still runs");
}

// ---- WV14 to WV16: one commit in flight while the next batch is read (AW-3) ----

#[tokio::test(flavor = "multi_thread")]
async fn lake_overlap_records_are_read_while_a_commit_waits() {
    let (rig, gate) = Rig::new(1, "overlap_read").await.gated();
    let running = rig.start(1, None, policy(100, 1 << 30));
    rig.append(&["a0"]).await;
    until("the first commit waits", || async { gate.started() == 1 }).await;

    rig.append(&["a1", "a2", "a3", "a4", "a5"]).await;
    until("all six records read", || async { rig.taken() == 6 }).await;

    gate.release(2);
    rig.until_snapshots(2).await;
    running.stop().await.expect("stop");
    let w = summary_w(&rig.table().await.expect("table"));
    let records = rig
        .log
        .read(&rig.stream, Partition::new(0), ReadFrom::Start)
        .await
        .expect("read")
        .take(6)
        .collect::<Vec<_>>()
        .await;
    let last = records.last().expect("six").as_ref().expect("record");
    assert_eq!(
        w.position(Partition::new(0)),
        Some(&last.next),
        "W at the end"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn lake_overlap_the_next_commit_waits_for_the_one_in_flight() {
    let (rig, gate) = Rig::new(1, "overlap_one").await.gated();
    let running = rig.start(1, None, policy(100, 1 << 30));
    rig.append(&["a0"]).await;
    until("the first commit waits", || async { gate.started() == 1 }).await;
    rig.append(&["a1"]).await;
    until("the second record read", || async { rig.taken() == 2 }).await;
    // The second batch is due 100 ms after its first record; give it well past that.
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(gate.started(), 1, "no second commit while one is in flight");

    gate.release(1);
    rig.until_snapshots(1).await;
    until("the second commit starts", || async { gate.started() == 2 }).await;
    let first = summary_w(&rig.table().await.expect("table"));
    gate.release(1);
    rig.until_snapshots(2).await;
    running.stop().await.expect("stop");

    assert_eq!(
        gate.most_in_flight
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    let ends: Vec<Position> = rig
        .log
        .read(&rig.stream, Partition::new(0), ReadFrom::Start)
        .await
        .expect("read")
        .take(2)
        .map(|record| record.expect("record").next)
        .collect()
        .await;
    let p0 = Partition::new(0);
    assert_eq!(first.position(p0), Some(&ends[0]), "batch 1 ends after a0");
    let second = summary_w(&rig.table().await.expect("table"));
    assert_eq!(second.position(p0), Some(&ends[1]), "batch 2 runs on to a1");
}

#[tokio::test(flavor = "multi_thread")]
async fn lake_overlap_a_key_in_two_batches_keeps_one_live_row() {
    let (rig, gate) = Rig::new(1, "overlap_keyed").await.keyed().gated();
    let running = rig.start(1, None, keyed_policy());
    rig.append_records(&[upsert(1, "a")]).await;
    until("the first commit waits", || async { gate.started() == 1 }).await;
    rig.append_records(&[upsert(1, "b"), upsert(2, "c")]).await;
    until("both batches read", || async { rig.taken() == 3 }).await;

    gate.release(2);
    rig.until_snapshots(2).await;
    running.stop().await.expect("stop");

    let table = rig.table().await.expect("table");
    assert_eq!(live_rows(&table).await, expected(&[(1, "b"), (2, "c")]));
    assert_index_matches_rebuild(&rig).await;
}

// ---- V20: a queued rewrite is applied after the next ingest commit ----

#[tokio::test(flavor = "multi_thread")]
async fn lake_pump_applies_a_queued_rewrite_after_an_ingest_commit_not_before() {
    let rig = Rig::new(1, "rewrite").await;
    let running = rig.start(1, None, policy(100, 1 << 30));
    rig.append(&["a0"]).await;
    rig.until_snapshots(1).await;
    running.stop().await.expect("stop");

    // Drive the committer directly: four queued manifest rewrites wait behind an ingest commit.
    let table = rig.table().await.expect("table");
    let w = summary_w(&table);
    let (queue, rewrites) = mpsc::channel(REWRITE_QUEUE);
    for _ in 0..REWRITE_QUEUE {
        queue
            .try_send(Rewrite::Manifests { start: 0 })
            .expect("queue has room");
    }
    let mut committer = Committer {
        store: rig.store.clone(),
        catalog: rig.catalog.clone(),
        table,
        w: w.clone(),
        layout: layout(),
        stream: rig.stream.clone(),
        mirror: Mirror {
            writer: WRITER.to_owned(),
            stream: rig.stream.as_str().to_owned(),
            incarnations: BTreeMap::new(),
        },
        rewrites,
        dropped: Vec::new(),
        index: None,
        last_source: None,
        committed: tokio::sync::watch::channel(w.clone()).0,
    };
    let before = rig.snapshots().await;
    assert_eq!(
        committer.rewrites.len(),
        REWRITE_QUEUE,
        "nothing applied before a commit"
    );

    rig.append(&["a1"]).await;
    let from = w
        .position(Partition::new(0))
        .expect("W of partition 0")
        .clone();
    let mut records = rig
        .log
        .read(&rig.stream, Partition::new(0), ReadFrom::At(from))
        .await
        .expect("read");
    let mut pending = committer.pending().expect("pending");
    pending
        .push(&records.next().await.expect("record").expect("ok"))
        .expect("push");
    committer.commit(pending).await.expect("commit");

    assert!(rig.snapshots().await > before, "the ingest commit landed");
    assert_eq!(committer.rewrites.len(), 0, "the commit drained the queue");
}

// ---- V21: table creation ----

#[tokio::test(flavor = "multi_thread")]
async fn lake_pump_creates_the_table_empty_with_format_two_no_retry_and_the_partition_spec() {
    let rig = Rig::new(1, "create").await;
    let running = rig.start(1, Some(3), policy(100, 1 << 30));
    until("the table", || async { rig.table().await.is_some() }).await;
    let table = rig.table().await.expect("table");

    let metadata = table.metadata();
    assert_eq!(metadata.format_version(), iceberg::spec::FormatVersion::V2);
    assert_eq!(
        metadata
            .properties()
            .get("commit.retry.num-retries")
            .map(String::as_str),
        Some("0")
    );
    assert_eq!(metadata.default_partition_spec().fields().len(), 1);
    assert_eq!(metadata.default_partition_spec().fields()[0].source_id, 3);
    assert_eq!(
        rig.snapshots().await,
        0,
        "an idle table has no snapshot, only a table"
    );
    running.stop().await.expect("stop");

    // A second claim loads the table and does not recreate it.
    let uuid = table.metadata().uuid();
    let again = rig.start(1, Some(3), policy(100, 1 << 30));
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(rig.table().await.expect("table").metadata().uuid(), uuid);
    again.stop().await.expect("stop");
}

#[tokio::test(flavor = "multi_thread")]
async fn lake_pump_writes_one_parquet_snapshot_whose_w_is_the_next_record() {
    let rig = Rig::new(1, "rows").await;
    let running = rig.start(1, Some(3), policy(100, 1 << 30));
    rig.append(&["a0", "a1", "a2"]).await;
    rig.until_snapshots(1).await;
    running.stop().await.expect("stop");

    let table = rig.table().await.expect("table");
    let snapshot = table.metadata().current_snapshot().expect("head");
    let rows: i64 = snapshot
        .summary()
        .additional_properties
        .get("added-records")
        .and_then(|v| v.parse().ok())
        .expect("added-records");
    assert_eq!(rows, 3);
    let w = summary_w(&table);
    let end = rig
        .log
        .0
        .end_positions(&rig.stream)
        .await
        .expect("end")
        .into_iter()
        .find(|(p, _)| *p == Partition::new(0))
        .expect("partition 0")
        .1;
    assert_eq!(
        w.position(Partition::new(0)).map(Position::identity),
        Some(end.identity())
    );
}

// ---- V26: the compactor on real files ----

async fn append_small_files(rig: &Rig, batches: u32) {
    let running = rig.start(1, None, policy(100, 1 << 30));
    for batch in 0..batches {
        rig.append(&[&format!("a{batch}")]).await;
        rig.until_snapshots(batch as usize + 1).await;
    }
    running.stop().await.expect("stop");
}

#[tokio::test(flavor = "multi_thread")]
async fn lake_compact_rewrites_small_files_and_never_commits() {
    let rig = Rig::new(1, "compact").await;
    append_small_files(&rig, 3).await;
    let table = rig.table().await.expect("table");
    let (files, _) = compact::live_files(&table).await.expect("files");
    assert_eq!(files.len(), 3);
    let head = table.metadata().current_snapshot_id();

    let rewrites = compact::plan_files(&rig.rt, &rig.catalog, &ident(), &layout(), &table, &files)
        .await
        .expect("plan");

    assert_eq!(rewrites.len(), 1, "one group of three small files");
    let Rewrite::Files {
        added,
        removed,
        start,
        ..
    } = &rewrites[0]
    else {
        panic!("a file rewrite");
    };
    assert_eq!((added.len(), removed.len()), (1, 3));
    assert_eq!(Some(*start), head);
    assert_eq!(
        rig.table()
            .await
            .expect("table")
            .metadata()
            .current_snapshot_id(),
        head,
        "planning and rewriting commit nothing"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn lake_compact_a_lone_small_file_sends_nothing() {
    let rig = Rig::new(1, "lone").await;
    append_small_files(&rig, 1).await;
    let table = rig.table().await.expect("table");
    let (files, _) = compact::live_files(&table).await.expect("files");

    let rewrites = compact::plan_files(&rig.rt, &rig.catalog, &ident(), &layout(), &table, &files)
        .await
        .expect("plan");

    assert!(rewrites.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn lake_compact_a_rewrite_over_a_file_removed_since_start_is_dropped_and_keeps_its_files() {
    let rig = Rig::new(1, "stale").await;
    append_small_files(&rig, 3).await;
    let table = rig.table().await.expect("table");
    let (files, _) = compact::live_files(&table).await.expect("files");
    let plan = compact::plan_files(&rig.rt, &rig.catalog, &ident(), &layout(), &table, &files)
        .await
        .expect("plan");
    let first = plan.into_iter().next().expect("group");
    let Rewrite::Files {
        added,
        removed,
        start,
        start_sequence,
        ..
    } = first
    else {
        panic!("a file rewrite");
    };
    let added_paths: Vec<String> = added.iter().map(|f| f.file_path().to_owned()).collect();
    let again = || Rewrite::Files {
        added: added.clone(),
        removed: removed.clone(),
        moved: Vec::new(),
        start,
        start_sequence,
    };
    let mut current = rig.table().await.expect("table");
    let mut dropped = Vec::new();

    apply_rewrite::<Shared>(&rig.catalog, &mut current, again(), &mut dropped, None)
        .await
        .expect("rewrite");
    assert!(dropped.is_empty(), "the first rewrite lands");
    // The same group again: its files are gone from the head.
    apply_rewrite::<Shared>(&rig.catalog, &mut current, again(), &mut dropped, None)
        .await
        .expect("rewrite");
    let (live, _) = compact::live_files(&current).await.expect("files");
    assert_eq!(live.len(), 1, "the stale rewrite added nothing");

    assert_eq!(dropped.len(), 1, "the stale group is dropped");
    for path in &added_paths {
        assert!(
            current.file_io().exists(path).await.expect("exists"),
            "the dropped group's files stay until the next ingest commit"
        );
    }
}

#[test]
fn lake_compact_the_compactor_never_commits_rewrite_results() {
    let source = include_str!("compact.rs");
    assert!(!source.contains(concat!("commit_rewrite", "_results(")));
}

// ---- D-IC13: cells land by field name, whatever the Iceberg field ids ----

#[tokio::test(flavor = "multi_thread")]
async fn lake_pump_cells_land_by_name_when_the_iceberg_ids_are_shuffled() {
    use futures::TryStreamExt;
    use iceberg::TableCreation;
    use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};

    let rig = Rig::new(1, "shuffled").await;
    let shuffled = Schema::builder()
        .with_fields([
            NestedField::optional(1, "c3", Type::Primitive(PrimitiveType::Timestamptz)).into(),
            NestedField::optional(2, "c1", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(3, "c2", Type::Primitive(PrimitiveType::Long)).into(),
        ])
        .build()
        .expect("schema");
    rig.inner
        .create_table(
            &NamespaceIdent::new("ns".to_owned()),
            TableCreation::builder()
                .name("t_1".to_owned())
                .schema(shuffled)
                .build(),
        )
        .await
        .expect("table");

    let running = rig.start(1, None, policy(100, 1 << 30));
    rig.append(&["a0"]).await;
    rig.until_snapshots(1).await;
    running.stop().await.expect("stop");

    let table = rig.table().await.expect("table");
    let batches: Vec<_> = table
        .scan()
        .build()
        .expect("scan")
        .to_arrow()
        .await
        .expect("stream")
        .try_collect()
        .await
        .expect("rows");
    let batch = &batches[0];
    let text = arrow::array::AsArray::as_string::<i32>(batch.column_by_name("c1").expect("c1"));
    let long = arrow::array::AsArray::as_primitive::<arrow::datatypes::Int64Type>(
        batch.column_by_name("c2").expect("c2"),
    );
    let micros = arrow::array::AsArray::as_primitive::<arrow::datatypes::TimestampMicrosecondType>(
        batch.column_by_name("c3").expect("c3"),
    );
    assert_eq!(
        (text.value(0), long.value(0), micros.value(0)),
        ("a0", 5, ARRIVED_US)
    );
}

// ---- step 2: keyed tables (program § 10.5) ----

use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::Int64Type;
use futures::TryStreamExt;
use iceberg::spec::Operation;

const KEYED_TABLE: TableId = TableId([8; 16]);

/// One bigint key (`c1`) and a text value (`c2`); partitioned by the key's bucket.
fn keyed_layout() -> LakeLayout {
    let rev = Revision::new(1).expect("revision");
    let column = |id, ty, nullable| LakeColumn {
        id: cid(id),
        ty,
        nullable,
        added_in: rev,
        dropped_in: None,
    };
    LakeLayout::new(LayoutSpec {
        table: KEYED_TABLE,
        revision: rev,
        stream: stair_codec::StreamKind::TableApi,
        columns: vec![
            column(1, LakeType::Bigint, false),
            column(2, LakeType::Varchar, true),
        ],
        key: vec![cid(1)],
        record_id_inputs: Vec::new(),
    })
    .expect("keyed layout")
}

fn cells(id: i64, value: &str) -> Vec<Cell> {
    vec![
        Cell {
            column: cid(1),
            value: Value::Bigint(id),
        },
        Cell {
            column: cid(2),
            value: Value::Varchar(value.to_owned()),
        },
    ]
}

fn upsert(id: i64, value: &str) -> LogRecord {
    let encoded =
        stair_codec::encode_put(&keyed_layout(), ARRIVED_US, cells(id, value)).expect("encode");
    LogRecord {
        key: encoded.key,
        value: Some(encoded.value),
    }
}

/// A tombstone is the put's key with no value (D-IC12).
fn tombstone(id: i64) -> LogRecord {
    LogRecord {
        value: None,
        ..upsert(id, "")
    }
}

fn keyed_policy() -> CommitPolicy {
    policy(100, 1 << 30)
}

/// The live rows of the head, the fork applying the position deletes.
async fn live_rows(table: &Table) -> Vec<(i64, String)> {
    let batches: Vec<RecordBatch> = table
        .scan()
        .build()
        .expect("scan")
        .to_arrow()
        .await
        .expect("arrow")
        .try_collect()
        .await
        .expect("batches");
    let mut rows = Vec::new();
    for batch in &batches {
        let ids = batch
            .column_by_name("c1")
            .expect("c1")
            .as_primitive::<Int64Type>();
        let values = batch.column_by_name("c2").expect("c2").as_string::<i32>();
        rows.extend((0..batch.num_rows()).map(|i| (ids.value(i), values.value(i).to_owned())));
    }
    rows.sort();
    rows
}

fn expected(rows: &[(i64, &str)]) -> Vec<(i64, String)> {
    rows.iter().map(|(id, v)| (*id, (*v).to_owned())).collect()
}

/// The oracle (§ 10.5): the stored index equals a rebuild from the head, and it is stamped
/// with the head.
async fn assert_index_matches_rebuild(rig: &Rig) {
    let table = rig.table().await.expect("table");
    let mut rebuilt: Vec<(Vec<u8>, String, i64)> = rows::head_key_rows(&table, &keyed_layout(), 2)
        .try_collect::<Vec<_>>()
        .await
        .expect("rebuild")
        .into_iter()
        .flatten()
        .map(|r| (r.key.as_bytes().to_vec(), r.file, r.pos))
        .collect();
    rebuilt.sort();
    let mut store = rig.store.0.lock().await;
    let stored: Vec<(Vec<u8>, String, i64)> = store
        .key_entries(KEYED_TABLE.0)
        .into_iter()
        .map(|e| (e.key, e.file, e.pos))
        .collect();
    assert_eq!(stored, rebuilt, "the index equals a rebuild");
    assert_eq!(
        store.key_head(KEYED_TABLE.0).await.expect("head"),
        table.metadata().current_snapshot_id()
    );
}

/// How many live delete files name each live data file; the program wants at most one.
async fn deletes_per_data_file(table: &Table) -> Vec<usize> {
    let (live, _) = compact::live_files(table).await.expect("files");
    let mut counts: HashMap<String, usize> = HashMap::new();
    for file in live
        .iter()
        .filter(|f| f.content_type() != iceberg::spec::DataContentType::Data)
    {
        *counts
            .entry(file.referenced_data_file().expect("target"))
            .or_default() += 1;
    }
    counts.into_values().collect()
}

/// U-PIC14: a delete file carries the partition and spec of the data file it names.
async fn assert_deletes_share_their_data_files_partition(table: &Table) {
    let (live, _) = compact::live_files(table).await.expect("files");
    for delete in live
        .iter()
        .filter(|f| f.content_type() != iceberg::spec::DataContentType::Data)
    {
        let target = live
            .iter()
            .find(|f| Some(f.file_path().to_owned()) == delete.referenced_data_file())
            .expect("the data file is live");
        assert_eq!(delete.partition(), target.partition());
        assert_eq!(delete.partition_spec_id(), target.partition_spec_id());
    }
}

fn head_operation(table: &Table) -> Operation {
    table
        .metadata()
        .current_snapshot()
        .expect("head")
        .summary()
        .operation
        .clone()
}

#[tokio::test(flavor = "multi_thread")]
async fn lake_keyed_updates_and_tombstones_leave_one_row_per_live_key() {
    let rig = Rig::new(1, "keyed_rows").await.keyed();
    let running = rig.start(1, None, keyed_policy());
    rig.append_records(&[upsert(1, "a"), upsert(2, "b"), upsert(3, "c")])
        .await;
    rig.until_snapshots(1).await;
    rig.append_records(&[upsert(2, "b2"), tombstone(3)]).await;
    rig.until_snapshots(2).await;
    rig.append_records(&[upsert(2, "b3"), upsert(4, "d")]).await;
    rig.until_snapshots(3).await;
    running.stop().await.expect("stop");

    let table = rig.table().await.expect("table");
    assert_eq!(
        live_rows(&table).await,
        expected(&[(1, "a"), (2, "b3"), (4, "d")])
    );
    assert_eq!(head_operation(&table), Operation::Overwrite);
    assert!(deletes_per_data_file(&table).await.iter().all(|n| *n == 1));
    assert_deletes_share_their_data_files_partition(&table).await;
    assert_index_matches_rebuild(&rig).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn lake_keyed_a_put_after_a_put_in_one_batch_keeps_the_last() {
    let rig = Rig::new(1, "keyed_last").await.keyed();
    let running = rig.start(1, None, keyed_policy());
    rig.append_records(&[
        upsert(1, "a"),
        upsert(1, "a2"),
        upsert(2, "b"),
        tombstone(2),
    ])
    .await;
    rig.until_snapshots(1).await;
    running.stop().await.expect("stop");

    let table = rig.table().await.expect("table");
    assert_eq!(live_rows(&table).await, expected(&[(1, "a2")]));
    assert_index_matches_rebuild(&rig).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn lake_keyed_a_tombstone_for_an_absent_key_commits_nothing_and_the_next_put_covers_it() {
    let rig = Rig::new(1, "keyed_carry").await.keyed();
    let running = rig.start(1, None, keyed_policy());
    rig.append_records(&[upsert(1, "a")]).await;
    rig.until_snapshots(1).await;

    rig.append_records(&[tombstone(9)]).await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(rig.snapshots().await, 1, "no commit for a no-op tombstone");

    rig.append_records(&[upsert(2, "b")]).await;
    rig.until_snapshots(2).await;
    running.stop().await.expect("stop");

    let table = rig.table().await.expect("table");
    assert_eq!(live_rows(&table).await, expected(&[(1, "a"), (2, "b")]));
    let end = rig
        .log
        .0
        .end_positions(&rig.stream)
        .await
        .expect("end")
        .into_iter()
        .find(|(p, _)| *p == Partition::new(0))
        .expect("partition 0")
        .1;
    assert_eq!(
        summary_w(&table)
            .position(Partition::new(0))
            .map(Position::identity),
        Some(end.identity()),
        "W covers the tombstone batch"
    );
    assert_index_matches_rebuild(&rig).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn lake_keyed_a_commit_that_landed_before_its_index_write_is_caught_up_on_restart() {
    let rig = Rig::new(1, "keyed_crash").await.keyed();
    let running = rig.start(1, None, keyed_policy());
    rig.append_records(&[upsert(1, "a"), upsert(2, "b")]).await;
    rig.until_snapshots(1).await;

    rig.store
        .0
        .lock()
        .await
        .inject(InjectedFault::KeyIndexWrite);
    rig.append_records(&[upsert(2, "b2"), upsert(3, "c")]).await;
    let stop = running.failure().await;
    assert_eq!(stop.retry_hint, RetryHint::Retryable, "{stop}");
    assert_eq!(rig.snapshots().await, 2, "the commit landed");

    let again = rig.start(1, None, keyed_policy());
    rig.append_records(&[upsert(4, "d")]).await;
    rig.until_snapshots(3).await;
    again.stop().await.expect("stop");

    let table = rig.table().await.expect("table");
    assert_eq!(
        live_rows(&table).await,
        expected(&[(1, "a"), (2, "b2"), (3, "c"), (4, "d")])
    );
    assert_index_matches_rebuild(&rig).await;
}

/// Plans the one compaction group of the head, as the compactor would.
async fn plan_one(rig: &Rig) -> Rewrite {
    let table = rig.table().await.expect("table");
    let (files, _) = compact::live_files(&table).await.expect("files");
    let mut rewrites = compact::plan_files(
        &rig.rt,
        &rig.catalog,
        &ident(),
        &keyed_layout(),
        &table,
        &files,
    )
    .await
    .expect("plan");
    assert_eq!(rewrites.len(), 1, "one group");
    rewrites.remove(0)
}

/// What the committer holds for a keyed table once it has claimed and reached the head.
async fn keyed_applier(rig: &Rig) -> (Shared, Mirror, KeyIndex) {
    let mut store = rig.store.clone();
    let state = store
        .claim(&ClaimRequest {
            writer: WRITER.to_owned(),
            stream: rig.stream.as_str().to_owned(),
            partitions: vec![(0, None)],
        })
        .await
        .expect("claim");
    let mirror = Mirror {
        writer: WRITER.to_owned(),
        stream: rig.stream.as_str().to_owned(),
        incarnations: state
            .parts
            .iter()
            .map(|p| (p.partition, p.incarnation))
            .collect(),
    };
    let table = rig.table().await.expect("table");
    let mut index = KeyIndex::open(&mut store, &keyed_layout(), keyed_layout().table().0)
        .await
        .expect("open");
    index
        .bring_to(&mut store, &mirror.progress(&summary_w(&table)), &table)
        .await
        .expect("bring_to");
    (store, mirror, index)
}

async fn apply_compaction(rig: &Rig, rewrite: Rewrite) {
    let (mut store, mirror, mut index) = keyed_applier(rig).await;
    let mut table = rig.table().await.expect("table");
    let progress = mirror.progress(&summary_w(&table));
    let mut dropped = Vec::new();
    apply_rewrite(
        &rig.catalog,
        &mut table,
        rewrite,
        &mut dropped,
        Some((&mut index, &mut store, &progress)),
    )
    .await
    .expect("rewrite");
    assert!(dropped.is_empty(), "the group landed");
}

/// Two commits of one key: its first row sits under a delete file, its second is live.
async fn two_versions_of_key_one(rig: &Rig) {
    let running = rig.start(1, None, keyed_policy());
    rig.append_records(&[upsert(1, "v1")]).await;
    rig.until_snapshots(1).await;
    rig.append_records(&[upsert(1, "v2")]).await;
    rig.until_snapshots(2).await;
    running.stop().await.expect("stop");
}

#[tokio::test(flavor = "multi_thread")]
async fn lake_keyed_compaction_without_an_update_lands_as_replace_and_the_entries_move() {
    let rig = Rig::new(1, "keyed_replace").await.keyed();
    two_versions_of_key_one(&rig).await;
    let rewrite = plan_one(&rig).await;

    apply_compaction(&rig, rewrite).await;

    let table = rig.table().await.expect("table");
    assert_eq!(head_operation(&table), Operation::Replace);
    assert_eq!(live_rows(&table).await, expected(&[(1, "v2")]));
    assert!(
        deletes_per_data_file(&table).await.is_empty(),
        "no dangling delete"
    );
    assert_index_matches_rebuild(&rig).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn lake_keyed_compaction_over_a_key_updated_since_the_plan_lands_as_overwrite_with_a_stale_delete()
 {
    let rig = Rig::new(1, "keyed_stale").await.keyed();
    two_versions_of_key_one(&rig).await;
    let rewrite = plan_one(&rig).await;
    let running = rig.start(1, None, keyed_policy());
    rig.append_records(&[upsert(1, "v3")]).await;
    rig.until_snapshots(3).await;
    running.stop().await.expect("stop");

    apply_compaction(&rig, rewrite).await;

    let table = rig.table().await.expect("table");
    assert_eq!(head_operation(&table), Operation::Overwrite);
    assert_eq!(
        live_rows(&table).await,
        expected(&[(1, "v3")]),
        "no stale row"
    );
    assert!(deletes_per_data_file(&table).await.iter().all(|n| *n == 1));
    assert_index_matches_rebuild(&rig).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn lake_keyed_the_index_refuses_to_plan_or_write_behind_the_head() {
    let rig = Rig::new(1, "keyed_behind").await.keyed();
    let mut store = rig.store.clone();
    let index = KeyIndex::open(&mut store, &keyed_layout(), keyed_layout().table().0)
        .await
        .expect("open");
    let mut ahead = KeyIndex::open(&mut store, &keyed_layout(), keyed_layout().table().0)
        .await
        .expect("open");
    let progress = Progress {
        writer: WRITER.to_owned(),
        stream: rig.stream.as_str().to_owned(),
        parts: Vec::new(),
    };

    let lookup = index.lookup(&mut store, Some(5), &[]).await;
    let apply = ahead
        .apply(
            &mut store,
            &progress,
            key_index::IndexChange::default(),
            Some(4),
            5,
        )
        .await;

    assert!(matches!(lookup, Err(LakeStop::Retryable(_))));
    assert!(matches!(apply, Err(LakeStop::Retryable(_))), "{apply:?}");
    assert_eq!(
        store
            .0
            .lock()
            .await
            .key_head(KEYED_TABLE.0)
            .await
            .expect("head"),
        None
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn lake_keyed_a_stamp_that_is_not_an_ancestor_rebuilds_in_chunks() {
    let rig = Rig::new(1, "keyed_rebuild").await.keyed();
    let running = rig.start(1, None, keyed_policy());
    rig.append_records(&[
        upsert(1, "a"),
        upsert(2, "b"),
        upsert(3, "c"),
        upsert(4, "d"),
        upsert(5, "e"),
    ])
    .await;
    rig.until_snapshots(1).await;
    running.stop().await.expect("stop");
    let (mut store, mirror, _) = keyed_applier(&rig).await;
    let table = rig.table().await.expect("table");
    let progress = mirror.progress(&summary_w(&table));
    let stamp = KeyIndexWrite {
        table: KEYED_TABLE.0,
        reset: false,
        clear_rows: &[],
        clear_keys: &[],
        set: &[],
        drop_files: &[],
        snapshot_id: Some(12_345),
    };
    store
        .commit_key_index(&progress, &stamp)
        .await
        .expect("bogus stamp");
    let mut index = KeyIndex::open(&mut store, &keyed_layout(), keyed_layout().table().0)
        .await
        .expect("open")
        .with_chunk_rows(2);

    let repair = index
        .bring_to(&mut store, &progress, &table)
        .await
        .expect("repair");

    assert_eq!(repair, key_index::Repair::Rebuilt);
    assert_index_matches_rebuild(&rig).await;
}

// ---- P12.38: a CDC mirror (V15) ----

fn cdc_layout() -> LakeLayout {
    let spec = LayoutSpec {
        stream: stair_codec::StreamKind::Cdc,
        ..stair_codec::LayoutSpec::from(keyed_layout())
    };
    LakeLayout::new(spec).expect("cdc layout")
}

#[test]
fn lake_cdc_each_mirror_generation_keeps_its_own_key_index() {
    let generation = |n: u32| LakeTableRef {
        namespace: "org".to_owned(),
        table: format!("t_a_g{n}"),
    };
    let (g0, g1) = (generation(0), generation(1));

    assert_ne!(index_id(&cdc_layout(), &g0), index_id(&cdc_layout(), &g1));
    assert_ne!(index_id(&cdc_layout(), &g0), cdc_layout().table().0);
    assert_eq!(
        index_id(&keyed_layout(), &g0),
        index_id(&keyed_layout(), &g1),
        "a Lake table keeps the index of its layout"
    );
    assert_eq!(index_id(&keyed_layout(), &g0), keyed_layout().table().0);
}

fn change(lsn: u64, ordinal: u64) -> stair_codec::SourcePosition {
    stair_codec::SourcePosition {
        lsn,
        class: stair_codec::PositionClass::Change,
        ordinal,
    }
}

fn cdc_put(id: i64, lsn: u64, ordinal: u64) -> LogRecord {
    cdc_put_on(&cdc_layout(), id, lsn, ordinal)
}

fn cdc_put_on(layout: &LakeLayout, id: i64, lsn: u64, ordinal: u64) -> LogRecord {
    let encoded =
        stair_codec::encode_cdc_put(layout, ARRIVED_US, change(lsn, ordinal), cells(id, "v"))
            .expect("encode");
    LogRecord {
        key: encoded.key,
        value: Some(encoded.value),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn lake_cdc_a_full_batch_extends_to_the_end_of_its_commit_lsn() {
    let rig = Rig::new(1, "cdc_cut").await.cdc();
    // One byte: the size threshold is reached by the first record.
    let running = rig.start(1, None, policy(600_000, 1));
    rig.append_records(&[
        cdc_put(1, 10, 0),
        cdc_put(2, 10, 1),
        cdc_put(3, 10, 2),
        cdc_put(4, 11, 0),
    ])
    .await;
    rig.until_snapshots(1).await;
    let table = rig.table().await.expect("table");
    assert_eq!(
        live_rows(&table).await,
        expected(&[(1, "v"), (2, "v"), (3, "v")]),
        "the batch did not cut inside commit LSN 10 and did not take LSN 11"
    );
    assert_eq!(summary_w(&table).source(), Some(change(10, 2)));
    running.stop().await.expect("stop");
}

fn copy_put(id: i64, lsn: u64, ordinal: u64) -> LogRecord {
    let position = stair_codec::SourcePosition {
        class: stair_codec::PositionClass::Copy,
        ..change(lsn, ordinal)
    };
    let encoded = stair_codec::encode_cdc_put(&cdc_layout(), ARRIVED_US, position, cells(id, "v"))
        .expect("encode");
    LogRecord {
        key: encoded.key,
        value: Some(encoded.value),
    }
}

const CDC_INTERVAL_MS: u64 = 300;

#[tokio::test(flavor = "multi_thread")]
async fn lake_cdc_a_timed_commit_never_cuts_inside_a_commit_lsn() {
    let rig = Rig::new(1, "cdc_timed").await.cdc();
    let running = rig.start(1, None, policy(CDC_INTERVAL_MS, 1 << 30));
    rig.append_records(&[cdc_put(1, 10, 0), cdc_put(2, 10, 1)])
        .await;
    rig.until_snapshots(1).await;
    // Past the next deadline: the first record of a new LSN arrives after the commit.
    tokio::time::sleep(Duration::from_millis(CDC_INTERVAL_MS + 100)).await;
    rig.append_records(&[cdc_put(3, 10, 2), cdc_put(4, 11, 0)])
        .await;
    rig.until_snapshots(2).await;
    let table = rig.table().await.expect("table");
    assert_eq!(
        live_rows(&table).await,
        expected(&[(1, "v"), (2, "v"), (3, "v"), (4, "v")]),
    );
    assert_eq!(summary_w(&table).source(), Some(change(11, 0)));
    running.stop().await.expect("stop");
}

#[tokio::test(flavor = "multi_thread")]
async fn lake_cdc_a_due_commit_waits_for_the_end_of_its_lsn() {
    let rig = Rig::new(1, "cdc_due").await.cdc();
    let running = rig.start(1, None, policy(CDC_INTERVAL_MS, 1 << 30));
    // Both records are ready before the deadline: the commit takes LSN 10 whole.
    rig.append_records(&[cdc_put(1, 10, 0), cdc_put(2, 10, 1), cdc_put(3, 11, 0)])
        .await;
    rig.until_snapshots(1).await;
    let table = rig.table().await.expect("table");
    let source = summary_w(&table).source();
    assert!(
        source == Some(change(10, 1)) || source == Some(change(11, 0)),
        "a snapshot never ends inside LSN 10: {source:?}"
    );
    running.stop().await.expect("stop");
}

#[tokio::test(flavor = "multi_thread")]
async fn lake_cdc_a_complete_lsn_commits_within_the_interval_with_nothing_after_it() {
    let rig = Rig::new(1, "cdc_idle").await.cdc();
    let running = rig.start(1, None, policy(CDC_INTERVAL_MS, 1 << 30));
    rig.append_records(&[cdc_put(1, 10, 0), cdc_put(2, 10, 1)])
        .await;
    tokio::time::timeout(
        Duration::from_millis(CDC_INTERVAL_MS) + Duration::from_secs(2),
        rig.until_snapshots(1),
    )
    .await
    .expect("a snapshot within interval plus 2 s");
    let table = rig.table().await.expect("table");
    assert_eq!(summary_w(&table).source(), Some(change(10, 1)));
    running.stop().await.expect("stop");
}

#[tokio::test(flavor = "multi_thread")]
async fn lake_cdc_copy_rows_do_not_hold_back_a_due_commit() {
    let rig = Rig::new(1, "cdc_copy").await.cdc();
    let running = rig.start(1, None, policy(CDC_INTERVAL_MS, 1 << 30));
    rig.append_records(&[copy_put(1, 10, 0), copy_put(2, 10, 1)])
        .await;
    tokio::time::timeout(
        Duration::from_millis(CDC_INTERVAL_MS) + Duration::from_secs(2),
        rig.until_snapshots(1),
    )
    .await
    .expect("copy rows commit by time");
    let table = rig.table().await.expect("table");
    assert_eq!(live_rows(&table).await, expected(&[(1, "v"), (2, "v")]));
    running.stop().await.expect("stop");
}

/// A CDC mirror of a keyless relation (D-CDC14): records are keyed by source position.
fn keyless_cdc_layout() -> LakeLayout {
    LakeLayout::new(LayoutSpec {
        key: Vec::new(),
        ..stair_codec::LayoutSpec::from(cdc_layout())
    })
    .expect("keyless cdc layout")
}

#[tokio::test(flavor = "multi_thread")]
async fn keyless_cdc_two_identical_inserts_append_two_rows_and_no_key_index() {
    let mut rig = Rig::new(1, "keyless_append").await;
    rig.layout = keyless_cdc_layout();
    let at = |lsn, ordinal| cdc_put_on(&rig.layout, 1, lsn, ordinal);
    let running = rig.start(1, None, policy(100, 1 << 30));
    rig.append_records(&[at(10, 0), at(10, 1), at(11, 0)]).await;
    rig.until_snapshots(1).await;
    let table = rig.table().await.expect("table");
    assert_eq!(
        live_rows(&table).await,
        expected(&[(1, "v"), (1, "v"), (1, "v")]),
        "identical rows at different positions stay separate"
    );
    assert_eq!(summary_w(&table).source(), Some(change(11, 0)));
    let id = index_id(
        &rig.layout,
        &LakeTableRef {
            namespace: "ns".to_owned(),
            table: "t_1".to_owned(),
        },
    );
    let mut store = rig.store.0.lock().await;
    assert!(store.key_entries(id).is_empty());
    assert_eq!(store.key_head(id).await.expect("head"), None);
    drop(store);
    running.stop().await.expect("stop");
}

#[tokio::test(flavor = "multi_thread")]
async fn keyless_cdc_a_source_not_above_the_previous_stops_permanent() {
    let mut rig = Rig::new(1, "keyless_order").await;
    rig.layout = keyless_cdc_layout();
    rig.append_records(&[
        cdc_put_on(&rig.layout, 1, 10, 1),
        cdc_put_on(&rig.layout, 1, 10, 1),
    ])
    .await;
    let err = rig.start(1, None, policy(100, 1 << 30)).failure().await;
    assert_eq!(err.retry_hint, RetryHint::Permanent, "{err}");
    assert!(err.to_string().contains("source order"), "{err}");
}

#[tokio::test(flavor = "multi_thread")]
async fn lake_cdc_a_source_not_above_the_previous_stops_permanent() {
    let rig = Rig::new(1, "cdc_order").await.cdc();
    rig.append_records(&[cdc_put(1, 10, 1), cdc_put(2, 10, 1)])
        .await;
    let err = rig.start(1, None, policy(100, 1 << 30)).failure().await;
    assert_eq!(err.retry_hint, RetryHint::Permanent, "{err}");
    assert!(err.to_string().contains("source order"), "{err}");
}

#[tokio::test(flavor = "multi_thread")]
async fn lake_cdc_the_highest_source_survives_a_restart_in_the_summary() {
    let rig = Rig::new(1, "cdc_restart").await.cdc();
    rig.append_records(&[cdc_put(1, 10, 0), cdc_put(2, 10, 1)])
        .await;
    let first = rig.start(1, None, policy(100, 1 << 30));
    rig.until_snapshots(1).await;
    first.stop().await.expect("clean stop");
    let table = rig.table().await.expect("table");
    assert_eq!(summary_w(&table).source(), Some(change(10, 1)));

    // A second writer repeats a position the mirror already applied.
    rig.append_records(&[cdc_put(3, 10, 1)]).await;
    let err = rig.start(1, None, policy(100, 1 << 30)).failure().await;
    assert!(err.to_string().contains("source order"), "{err}");
}

// ---- P12.41: serving ----

fn heard_count(heard: &mut tokio::sync::mpsc::UnboundedReceiver<crate::task::TaskEvent>) -> usize {
    std::iter::from_fn(|| heard.try_recv().ok()).count()
}

async fn heard_one(heard: &mut tokio::sync::mpsc::UnboundedReceiver<crate::task::TaskEvent>) {
    tokio::time::timeout(WAIT, heard.recv())
        .await
        .expect("a serving signal")
        .expect("the signal channel is open");
}

#[tokio::test(flavor = "multi_thread")]
async fn serving_materialize_waits_for_end() {
    let rig = Rig::new(1, "serving_lag").await;
    rig.append(&["a0", "a1"]).await;
    let (signal, mut heard) = ServingSignal::listening();
    let running = rig.start_serving(1, None, policy(500, 1 << 30), signal);

    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(heard_count(&mut heard), 0, "the table lags the log");
    rig.until_snapshots(1).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        heard_count(&mut heard),
        1,
        "one signal after the covering commit"
    );
    running.stop().await.expect("stop");
}

#[tokio::test(flavor = "multi_thread")]
async fn serving_materialize_at_end_signals_once_readers_open() {
    let rig = Rig::new(1, "serving_end").await;
    rig.append(&["a0"]).await;
    let first = rig.start(1, None, policy(100, 1 << 30));
    rig.until_snapshots(1).await;
    first.stop().await.expect("stop");

    let (signal, mut heard) = ServingSignal::listening();
    let running = rig.start_serving(1, None, policy(60_000, 1 << 30), signal);
    heard_one(&mut heard).await;
    assert_eq!(rig.snapshots().await, 1, "no new commit was needed");
    running.stop().await.expect("stop");

    let rig = Rig::new(1, "serving_empty").await;
    let (signal, mut heard) = ServingSignal::listening();
    let running = rig.start_serving(1, None, policy(60_000, 1 << 30), signal);
    heard_one(&mut heard).await;
    running.stop().await.expect("stop");
}

// ---- LC3: the commit interval setting ----

#[test]
fn lake_interval_policy_keeps_the_128_mib_size_bound() {
    let policy = CommitPolicy::every(Duration::from_secs(1));
    assert_eq!(policy.interval, Duration::from_secs(1));
    assert_eq!(policy.max_bytes, 128 * 1024 * 1024);
}

#[tokio::test(flavor = "multi_thread")]
async fn lake_interval_a_one_second_policy_commits_between_one_and_two_and_a_half_seconds() {
    let rig = Rig::new(1, "lc3_one_second").await;
    let running = rig.start(1, None, CommitPolicy::every(Duration::from_secs(1)));
    let started = tokio::time::Instant::now();
    rig.append(&["a0"]).await;
    tokio::time::sleep(Duration::from_millis(900)).await;
    assert_eq!(rig.snapshots().await, 0, "no snapshot before 1 s");
    tokio::time::timeout(Duration::from_millis(1600), rig.until_snapshots(1))
        .await
        .expect("a snapshot by 2.5 s");
    assert!(started.elapsed() >= Duration::from_secs(1));
    running.stop().await.expect("stop");
}

fn metrics_alone() -> GateHold {
    let alone = METRICS_GATE.enter(-1);
    crate::metrics::clear_lake_commit_series();
    alone
}

fn trigger_count(trigger: &str) -> u64 {
    let series = format!("stair_lake_commit_triggers_total{{trigger=\"{trigger}\"}} ");
    stair_metrics::encode()
        .lines()
        .find_map(|line| line.strip_prefix(&series))
        .map_or(0, |count| count.trim().parse().expect("a counter value"))
}

#[tokio::test(flavor = "multi_thread")]
async fn lake_interval_each_commit_counts_the_trigger_that_closed_it() {
    let _alone = metrics_alone();
    let row = 2 + 8 + 8;
    let timed = Rig::alone(1, "lc3_trigger_interval").await;
    let running = timed.start(1, None, policy(200, 1 << 30));
    timed.append(&["a0"]).await;
    timed.until_snapshots(1).await;
    running.stop().await.expect("stop");
    assert_eq!(trigger_count("interval"), 1);

    let sized = Rig::alone(1, "lc3_trigger_size").await;
    let running = sized.start(1, None, policy(60_000, row));
    sized.append(&["a0"]).await;
    sized.until_snapshots(1).await;
    running.stop().await.expect("stop");
    assert_eq!(trigger_count("size"), 1);

    let mirror = Rig::alone(1, "lc3_trigger_lsn").await.cdc();
    let running = mirror.start(1, None, policy(200, 1 << 30));
    mirror
        .append_records(&[cdc_put(1, 10, 0), cdc_put(2, 10, 1)])
        .await;
    mirror.until_snapshots(1).await;
    running.stop().await.expect("stop");
    assert_eq!(trigger_count("lsn_boundary"), 1);
    assert_eq!(trigger_count("interval"), 1);
}

/// (sample count, sum of seconds) of one `stair_lake_stage_seconds` stage.
fn stage_samples(stage: &str) -> (u64, f64) {
    let page = stair_metrics::encode();
    let find = |suffix: &str| {
        let series = format!("stair_lake_stage_seconds_{suffix}{{stage=\"{stage}\"}} ");
        page.lines()
            .find_map(|line| line.strip_prefix(&series))
            .map(|value| value.trim().parse::<f64>().expect("a number"))
    };
    (
        find("count").map_or(0, |count| count as u64),
        find("sum").unwrap_or(0.0),
    )
}

fn now_us() -> i64 {
    let since = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("after the epoch");
    i64::try_from(since.as_micros()).expect("fits i64")
}

#[tokio::test(flavor = "multi_thread")]
async fn lake_freshness_stages_cover_append_to_snapshot() {
    let _alone = metrics_alone();
    let rig = Rig::alone(1, "lc4_stages").await;
    let running = rig.start(1, None, policy(1_000, 1 << 30));
    let layout = layout();
    let cells = vec![
        Cell {
            column: cid(1),
            value: Value::Varchar("a0".to_owned()),
        },
        Cell {
            column: cid(2),
            value: Value::Bigint(5),
        },
        Cell {
            column: cid(3),
            value: Value::Timestamptz(ARRIVED_US),
        },
    ];
    let arrived = now_us();
    let encoded = stair_codec::encode_put(&layout, arrived, cells).expect("encode");
    let record = LogRecord {
        key: encoded.key,
        value: Some(encoded.value),
    };
    let appended = tokio::time::Instant::now();
    rig.append_records(&[record]).await;
    rig.until_snapshots(1).await;
    let total = appended.elapsed().as_secs_f64();
    running.stop().await.expect("stop");

    let stages = ["log_wait", "pending", "commit"].map(stage_samples);
    for ((count, _), name) in stages.iter().zip(["log_wait", "pending", "commit"]) {
        assert_eq!(*count, 1, "one {name} sample");
    }
    let sum: f64 = stages.iter().map(|(_, seconds)| seconds).sum();
    assert!(
        (sum - total).abs() <= total * 0.2 + 0.25,
        "stages {sum:.3}s vs append to snapshot {total:.3}s"
    );
}

// ---- V11: the size tick (P20.1 D9, PD11) ----

#[test]
fn size_tick_waits_for_the_next_utc_hour_plus_under_ten_minutes() {
    let now = SystemTime::UNIX_EPOCH + Duration::from_secs(7 * 3600 + 3000);
    for _ in 0..100 {
        let delay = size_tick_delay(now);
        assert!(
            (Duration::from_secs(600)..Duration::from_secs(1200)).contains(&delay),
            "{delay:?}"
        );
    }
}

#[test]
fn size_tick_configs_name_their_org_and_subject() {
    let config = materialize_config(None);
    assert_eq!(config.org.as_str(), "acme");
    assert_eq!(
        config.subject.to_string(),
        "table:00000000-0000-0000-0000-000000000001"
    );
    for key in ["org", "subject"] {
        let mut blob = config_blob(&[]);
        blob.as_object_mut().expect("object").remove(key);
        let err = serde_json::from_value::<MaterializeConfig>(blob)
            .err()
            .unwrap_or_else(|| panic!("a config without {key} must fail decode"));
        assert!(err.to_string().contains(key), "{err}");
    }
    for refused in ["table:t_1", "output:", "database"] {
        let blob = config_blob(&[("subject", json!(refused))]);
        assert!(
            serde_json::from_value::<MaterializeConfig>(blob).is_err(),
            "{refused}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn size_tick_reports_the_tables_bytes_under_its_org_and_subject() {
    let memory = MemoryCatalogBuilder::default()
        .load(
            "memory",
            HashMap::from([(
                MEMORY_CATALOG_WAREHOUSE.to_owned(),
                "memory://size".to_owned(),
            )]),
        )
        .await
        .expect("memory catalog");
    let inner: Arc<dyn Catalog> = Arc::new(memory);
    inner
        .create_namespace(&NamespaceIdent::new("ns".to_owned()), HashMap::new())
        .await
        .expect("namespace");
    let catalog = IcebergCatalog::from_catalog(inner, &test_config(), &SecretSource::from_env())
        .expect("catalog");
    let config = materialize_config(None);
    open_table(&catalog, &config, None).await.expect("table");
    let (usage, mut queued) = Usage::channel();

    let tick = tokio::spawn(run_size_tick(
        catalog,
        config.table,
        config.org,
        config.subject.clone(),
        usage,
    ));
    let event = queued.recv().await.expect("one sample");
    tick.abort();

    assert_eq!(event.org.as_str(), "acme");
    assert_eq!(event.subject, Some(config.subject));
    assert_eq!(event.value, 0, "a table with no snapshot holds nothing");
}

// ---- P13.13: the mover beside the pump ----

/// One saved row of `table`, in the cells of `layout()`.
fn save(rig: &Rig, table: [u8; 16]) {
    let cells = ["a", "5", "2026-12-02 10:00:00+00"];
    rig.log
        .0
        .save_row(table, cells.map(|cell| Some(cell.to_owned())).to_vec());
}

#[tokio::test(flavor = "multi_thread")]
async fn p1313_the_pump_moves_saved_rows_into_the_table() {
    let rig = Rig::new(1, "saved").await;
    let running = rig.start(1, None, policy(100, 1 << 30));
    save(&rig, rig.layout.table().0);
    rig.until_snapshots(1).await;
    running.stop().await.expect("clean stop");

    assert!(rig.log.0.saved_left().is_empty());
    let table = rig.table().await.expect("table");
    let rows = table
        .metadata()
        .current_snapshot()
        .and_then(|snapshot| {
            snapshot
                .summary()
                .additional_properties
                .get("total-records")
        })
        .cloned();
    assert_eq!(rows.as_deref(), Some("1"));
}

#[tokio::test(flavor = "multi_thread")]
async fn p1313_a_lake_copy_and_the_execution_log_have_no_mover() {
    let mut execution_log = Rig::new(1, "saved_run_log").await;
    // The org of `materialize_config`.
    execution_log.layout = stair_runlog::layout(stair_runlog::table_id("acme"));
    for rig in [Rig::new(1, "saved_cdc").await.cdc(), execution_log] {
        save(&rig, rig.layout.table().0);
        let running = rig.start(1, None, policy(100, 1 << 30));
        until("the table", || async { rig.table().await.is_some() }).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        running.stop().await.expect("clean stop");

        assert_eq!(rig.log.0.saved_left(), [(1, None)]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn p1313_a_row_of_a_newer_layout_stops_the_pump_to_start_again() {
    let rig = Rig::new(1, "saved_newer").await;
    rig.log.0.save_row(rig.layout.table().0, vec![None; 4]);
    let err = rig.start(1, None, policy(100, 1 << 30)).failure().await;

    assert_eq!(err.retry_hint, RetryHint::Retryable, "{err}");
    assert!(err.to_string().contains("newer revision"), "{err}");
    assert_eq!(rig.log.0.saved_left(), [(1, None)]);
}
