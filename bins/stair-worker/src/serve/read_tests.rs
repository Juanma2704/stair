// SPDX-License-Identifier: Apache-2.0
//! The Lake read path end to end against fakes (Lake read tickets): a fake controller, the
//! fork's in-memory catalog over a scratch directory, and a storage factory that counts what
//! the reader asks of the object store. No database, no Lakekeeper, no network.

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};

use arrow::array::{ArrayRef, Int64Array, RecordBatch};
use async_trait::async_trait;
use bytes::Bytes;
use futures::TryStreamExt;
use futures::stream::BoxStream;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::io::{
    FileMetadata, FileRead, FileWrite, InputFile, ListEntry, LocalFsStorage, OutputFile, Storage,
    StorageConfig, StorageFactory,
};
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::{DataFileFormat, NestedField, PrimitiveType, Schema as IcebergSchema, Type};
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation};
use serde::{Deserialize, Serialize};
use stair_batch::{AdHocEngine, BatchRuntime, QueryEngine};
use stair_bridge::{
    CatalogName, IcebergAuth, IcebergCatalog, IcebergConfig, OrgId, S3Storage, SecretSource,
};
use stair_control::pb::control as pb;
use tonic::Status;

use super::catalog::{ControllerTables, DirectoryCatalog, ReaderCatalogs, namespace_of};

/// The label the fake controller serves, and the Iceberg table behind it.
pub(super) const LABEL: &str = "events";
pub(super) const TABLE: &str = "t_00ff";
pub(super) const ORG: &str = "acme";

/// What the reader asked of the object store, across every storage the factory built.
#[derive(Debug, Default)]
pub(super) struct Counts {
    /// Storage clients built: one per `FileIO` that touched a file.
    pub(super) clients: AtomicUsize,
    /// Whole-file reads (manifest lists, manifests, metadata).
    pub(super) reads: AtomicUsize,
    /// Ranged readers opened (data files).
    pub(super) opens: AtomicUsize,
    /// Every path read, in order.
    pub(super) paths: StdMutex<Vec<String>>,
}

impl Counts {
    /// The paths read so far, for a later [`Counts::read_since`].
    pub(super) fn mark(&self) -> usize {
        self.paths.lock().expect("paths").len()
    }

    /// The paths read since `mark`.
    pub(super) fn read_since(&self, mark: usize) -> Vec<String> {
        self.paths.lock().expect("paths")[mark..].to_vec()
    }
}

/// Local files, counted.
#[derive(Debug, Default, Serialize, Deserialize)]
pub(super) struct CountingFactory {
    #[serde(skip)]
    pub(super) counts: Arc<Counts>,
}

#[typetag::serde(name = "stair_worker_test_counting_factory")]
impl StorageFactory for CountingFactory {
    fn build(&self, _config: &StorageConfig) -> iceberg::Result<Arc<dyn Storage>> {
        self.counts.clients.fetch_add(1, Ordering::SeqCst);
        Ok(Arc::new(CountingStorage {
            inner: LocalFsStorage::new(),
            counts: Arc::clone(&self.counts),
        }))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CountingStorage {
    inner: LocalFsStorage,
    #[serde(skip)]
    counts: Arc<Counts>,
}

#[async_trait]
#[typetag::serde(name = "stair_worker_test_counting_storage")]
impl Storage for CountingStorage {
    async fn exists(&self, path: &str) -> iceberg::Result<bool> {
        self.inner.exists(path).await
    }

    async fn metadata(&self, path: &str) -> iceberg::Result<FileMetadata> {
        self.inner.metadata(path).await
    }

    async fn read(&self, path: &str) -> iceberg::Result<Bytes> {
        self.counts.reads.fetch_add(1, Ordering::SeqCst);
        self.counts
            .paths
            .lock()
            .expect("paths")
            .push(path.to_owned());
        self.inner.read(path).await
    }

    async fn reader(&self, path: &str) -> iceberg::Result<Box<dyn FileRead>> {
        self.counts.opens.fetch_add(1, Ordering::SeqCst);
        self.inner.reader(path).await
    }

    async fn write(&self, path: &str, bs: Bytes) -> iceberg::Result<()> {
        self.inner.write(path, bs).await
    }

    async fn writer(&self, path: &str) -> iceberg::Result<Box<dyn FileWrite>> {
        self.inner.writer(path).await
    }

    async fn delete(&self, path: &str) -> iceberg::Result<()> {
        self.inner.delete(path).await
    }

    async fn delete_prefix(&self, path: &str) -> iceberg::Result<()> {
        self.inner.delete_prefix(path).await
    }

    async fn delete_stream(&self, paths: BoxStream<'static, String>) -> iceberg::Result<()> {
        self.inner.delete_stream(paths).await
    }

    async fn list(
        &self,
        path: &str,
        recursive: bool,
    ) -> iceberg::Result<BoxStream<'static, iceberg::Result<ListEntry>>> {
        self.inner.list(path, recursive).await
    }

    fn new_input(&self, path: &str) -> iceberg::Result<InputFile> {
        Ok(InputFile::new(Arc::new(self.clone()), path.to_owned()))
    }

    fn new_output(&self, path: &str) -> iceberg::Result<OutputFile> {
        Ok(OutputFile::new(Arc::new(self.clone()), path.to_owned()))
    }
}

/// A scratch warehouse, removed when the test ends.
pub(super) struct Lake {
    pub(super) dir: std::path::PathBuf,
    pub(super) inner: Arc<dyn Catalog>,
    pub(super) catalog: IcebergCatalog,
    pub(super) counts: Arc<Counts>,
}

impl Drop for Lake {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn config() -> IcebergConfig {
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

/// The org's namespace with one Lake table of column `c1`, holding `rows` ids in one commit
/// per entry of `commits` (each entry is how many rows that commit adds).
pub(super) async fn lake(tag: &str, commits: &[i64]) -> Lake {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "lake_read_{tag}_{}_{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("warehouse");
    let factory = CountingFactory::default();
    let counts = Arc::clone(&factory.counts);
    let inner: Arc<dyn Catalog> = Arc::new(
        MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(factory))
            .load(
                "memory",
                HashMap::from([(
                    MEMORY_CATALOG_WAREHOUSE.to_owned(),
                    format!("file://{}", dir.display()),
                )]),
            )
            .await
            .expect("memory catalog"),
    );
    let namespace = NamespaceIdent::new(namespace_of(ORG));
    inner
        .create_namespace(&namespace, HashMap::new())
        .await
        .expect("namespace");
    let schema = IcebergSchema::builder()
        .with_fields(vec![
            NestedField::optional(1, "c1", Type::Primitive(PrimitiveType::Long)).into(),
        ])
        .build()
        .expect("schema");
    let mut table = inner
        .create_table(
            &namespace,
            TableCreation::builder()
                .name(TABLE.to_owned())
                .schema(schema)
                .build(),
        )
        .await
        .expect("table");
    let mut next = 0i64;
    for &rows in commits {
        let ids: Vec<i64> = (next..next + rows).collect();
        next += rows;
        table = append(&*inner, &table, ids).await;
    }
    let catalog =
        IcebergCatalog::from_catalog(Arc::clone(&inner), &config(), &SecretSource::from_env())
            .expect("catalog");
    Lake {
        dir,
        inner,
        catalog,
        counts,
    }
}

/// One fast append of one data file holding `ids`.
async fn append(
    catalog: &dyn Catalog,
    table: &iceberg::table::Table,
    ids: Vec<i64>,
) -> iceberg::table::Table {
    let metadata = table.metadata();
    let schema = metadata.current_schema().clone();
    let parquet = ParquetWriterBuilder::from_table_properties(
        &iceberg::spec::TableProperties::try_from(metadata.properties()).expect("props"),
        schema.clone(),
    )
    .expect("parquet");
    let rolling = RollingFileWriterBuilder::new(
        parquet,
        128 * 1024 * 1024,
        table.file_io().clone(),
        DefaultLocationGenerator::new(metadata).expect("locations"),
        DefaultFileNameGenerator::new(
            format!("part-{}", ids.first().copied().unwrap_or_default()),
            None,
            DataFileFormat::Parquet,
        ),
    );
    let mut writer = DataFileWriterBuilder::new(rolling)
        .build(None)
        .await
        .expect("writer");
    let arrow = Arc::new(schema_to_arrow_schema(&schema).expect("arrow"));
    let column: ArrayRef = Arc::new(Int64Array::from(ids));
    writer
        .write(RecordBatch::try_new(arrow, vec![column]).expect("batch"))
        .await
        .expect("write");
    let files = writer.close().await.expect("close");
    let tx = Transaction::new(table);
    let tx = tx
        .fast_append()
        .add_data_files(files)
        .apply(tx)
        .expect("append");
    tx.commit(catalog).await.expect("commit")
}

/// A controller that answers every label with the Lake table `TABLE` of `ORG`, column `id`.
pub(super) struct LakeController;

impl ControllerTables for LakeController {
    fn get(
        &self,
        _request: pb::GetStairTableRequest,
    ) -> impl Future<Output = Result<pb::GetStairTableResponse, Status>> + Send {
        std::future::ready(Ok(pb::GetStairTableResponse {
            answer: Some(pb::get_stair_table_response::Answer::Table(
                pb::StairTable {
                    shape: Some(pb::stair_table::Shape::Lake(pb::LakeShape {
                        table: Some(pb::LakeTableRef {
                            namespace: namespace_of(ORG),
                            table: TABLE.into(),
                        }),
                        ..Default::default()
                    })),
                    columns: vec![pb::StairTableColumn {
                        id: 1,
                        name: "id".into(),
                        data_type: "bigint".into(),
                        nullable: true,
                    }],
                    ..Default::default()
                },
            )),
        }))
    }
}

pub(super) type ReadEngine = AdHocEngine<DirectoryCatalog<LakeController, ReaderCatalogs>>;

/// The worker's real reader path over `lake`: directory catalog, reader catalogs, engine.
pub(super) fn engine(lake: &Lake) -> ReadEngine {
    let readers = ReaderCatalogs::seeded(OrgId::new(ORG), lake.catalog.clone());
    AdHocEngine::new(
        Arc::new(BatchRuntime::new(64 * 1024 * 1024)),
        DirectoryCatalog::with_lake(LakeController, readers),
        NonZeroUsize::new(2).expect("two"),
    )
}

/// One statement as the Table API sends it: plan for the schema, then stream the rows.
pub(super) async fn statement(engine: &ReadEngine, sql: &str) -> Vec<i64> {
    engine.schema_of(ORG, sql).await.expect("schema");
    let batches: Vec<RecordBatch> = engine
        .stream(ORG, sql)
        .await
        .expect("plans")
        .try_collect()
        .await
        .expect("runs");
    let mut ids: Vec<i64> = batches
        .iter()
        .flat_map(|batch| {
            let column = batch.column(0).as_any().downcast_ref::<Int64Array>();
            column.expect("ids").values().to_vec()
        })
        .collect();
    ids.sort_unstable();
    ids
}

#[tokio::test]
async fn lake_read_every_stage_has_a_sample_after_one_statement() {
    use stair_flight::Authorizer;

    crate::metrics::init();
    let lake = lake("stages", &[10, 10]).await;
    let engine = engine(&lake);
    let control = crate::control_fake::FakeControl::default().with_query_token(ORG, "acme-token");
    let authorizer = super::authz::TokenAuthorizer::new(
        control.client().await,
        Arc::new(KnowsEveryOrg) as Arc<dyn super::authz::OrgDirectory>,
    );

    authorizer
        .authorize(ORG, Some("Bearer acme-token"))
        .await
        .expect("authorized");
    let ids = statement(&engine, &format!("SELECT \"id\" FROM \"{LABEL}\"")).await;

    assert_eq!(ids, (0..20).collect::<Vec<i64>>());
    assert!(
        lake.counts.opens.load(Ordering::SeqCst) > 0,
        "the data files were read through the counted storage"
    );
    let page = stair_metrics::encode();
    for stage in [
        "authorize",
        "get_table",
        "load_table",
        "plan_files",
        "physical_plan",
        "data_read",
    ] {
        let line = format!("stair_lake_read_stage_seconds_count{{stage=\"{stage}\"}} ");
        let count: u64 = page
            .lines()
            .find_map(|l| l.strip_prefix(&line))
            .and_then(|n| n.trim().parse().ok())
            .unwrap_or(0);
        assert!(count > 0, "no sample for {stage}:\n{page}");
    }
    assert!(
        page.contains("stair_lake_read_manifests_count"),
        "manifest count missing:\n{page}"
    );
}

struct KnowsEveryOrg;

#[async_trait]
impl super::authz::OrgDirectory for KnowsEveryOrg {
    async fn knows(&self, _org: &str) -> Result<bool, Status> {
        Ok(true)
    }
}

#[tokio::test]
async fn manifest_cache_a_second_statement_reads_no_manifest_and_none_is_read_twice() {
    let lake = lake("manifest_cache", &[5, 5, 5]).await;
    let engine = engine(&lake);
    let sql = format!("SELECT \"id\" FROM \"{LABEL}\"");

    let start = lake.counts.mark();
    let first = statement(&engine, &sql).await;
    let between = lake.counts.mark();
    let second = statement(&engine, &sql).await;

    assert_eq!(first, (0..15).collect::<Vec<i64>>());
    assert_eq!(second, first);
    let avro = |paths: Vec<String>| -> Vec<String> {
        paths.into_iter().filter(|p| p.ends_with(".avro")).collect()
    };
    let cold = avro(lake.counts.read_since(start));
    let warm = avro(lake.counts.read_since(between));
    assert_eq!(
        cold.len(),
        4,
        "the first statement reads the manifest list and three manifests: {cold:?}"
    );
    assert!(warm.is_empty(), "the second statement read {warm:?}");
    let mut unique = cold.clone();
    unique.sort();
    unique.dedup();
    assert_eq!(unique.len(), cold.len(), "a file read twice: {cold:?}");
}

// ---- LV6: one object store client per table across statements ----

/// A credential provider that is never asked for a credential: the counting storage reads
/// local files. It only stands for the provider the REST catalog vends with each table.
#[derive(Debug)]
struct VendedProvider;

#[async_trait]
impl iceberg::io::StorageCredentialProvider for VendedProvider {
    async fn load_credential_with_minimum_validity(
        &self,
        _path: &str,
        _minimum_validity: std::time::Duration,
    ) -> iceberg::Result<iceberg::io::StorageCredential> {
        Err(iceberg::Error::new(
            iceberg::ErrorKind::FeatureUnsupported,
            "the test provider vends nothing",
        ))
    }
}

/// Local files, counted, for a file IO that carries a credential provider.
#[derive(Debug, Default, Serialize, Deserialize)]
struct VendedFactory {
    #[serde(skip)]
    counts: Arc<Counts>,
}

#[typetag::serde(name = "stair_worker_test_vended_factory")]
impl StorageFactory for VendedFactory {
    fn build(&self, _config: &StorageConfig) -> iceberg::Result<Arc<dyn Storage>> {
        Err(iceberg::Error::new(
            iceberg::ErrorKind::FeatureUnsupported,
            "a vended table always has a provider",
        ))
    }

    fn build_with_credentials(
        &self,
        _config: &StorageConfig,
        _provider: Arc<dyn iceberg::io::StorageCredentialProvider>,
    ) -> iceberg::Result<Arc<dyn Storage>> {
        Ok(Arc::new(CountingStorage {
            inner: LocalFsStorage::new(),
            counts: Arc::clone(&self.counts),
        }))
    }
}

/// The in-memory catalog, but each loaded table carries a vended credential provider the way
/// the REST catalog hands one out: the provider of a table still alive is reused, otherwise a
/// new one is made. OpenDAL keys its object store clients by that provider, so each new
/// provider stands for a new client and new connections.
#[derive(Debug)]
struct VendingCatalog {
    inner: Arc<dyn Catalog>,
    providers: StdMutex<HashMap<iceberg::TableIdent, std::sync::Weak<VendedProvider>>>,
    vended: AtomicUsize,
    factory: Arc<VendedFactory>,
}

impl VendingCatalog {
    fn provider(&self, ident: &iceberg::TableIdent) -> Arc<VendedProvider> {
        let mut providers = self.providers.lock().expect("providers");
        if let Some(alive) = providers.get(ident).and_then(std::sync::Weak::upgrade) {
            return alive;
        }
        let provider = Arc::new(VendedProvider);
        providers.insert(ident.clone(), Arc::downgrade(&provider));
        self.vended.fetch_add(1, Ordering::SeqCst);
        provider
    }
}

type IResult<T> = iceberg::Result<T>;

#[async_trait]
impl Catalog for VendingCatalog {
    async fn list_namespaces(&self, p: Option<&NamespaceIdent>) -> IResult<Vec<NamespaceIdent>> {
        self.inner.list_namespaces(p).await
    }
    async fn create_namespace(
        &self,
        n: &NamespaceIdent,
        p: HashMap<String, String>,
    ) -> IResult<iceberg::Namespace> {
        self.inner.create_namespace(n, p).await
    }
    async fn get_namespace(&self, n: &NamespaceIdent) -> IResult<iceberg::Namespace> {
        self.inner.get_namespace(n).await
    }
    async fn namespace_exists(&self, n: &NamespaceIdent) -> IResult<bool> {
        self.inner.namespace_exists(n).await
    }
    async fn update_namespace(
        &self,
        n: &NamespaceIdent,
        p: HashMap<String, String>,
    ) -> IResult<()> {
        self.inner.update_namespace(n, p).await
    }
    async fn drop_namespace(&self, n: &NamespaceIdent) -> IResult<()> {
        self.inner.drop_namespace(n).await
    }
    async fn list_tables(&self, n: &NamespaceIdent) -> IResult<Vec<iceberg::TableIdent>> {
        self.inner.list_tables(n).await
    }
    async fn create_table(
        &self,
        n: &NamespaceIdent,
        c: TableCreation,
    ) -> IResult<iceberg::table::Table> {
        self.inner.create_table(n, c).await
    }
    async fn load_table(&self, t: &iceberg::TableIdent) -> IResult<iceberg::table::Table> {
        let loaded = self.inner.load_table(t).await?;
        let file_io = iceberg::io::FileIOBuilder::new(Arc::clone(&self.factory) as _)
            .with_credential_provider(self.provider(t))
            .build();
        let mut builder = iceberg::table::Table::builder()
            .metadata(loaded.metadata_ref())
            .identifier(loaded.identifier().clone())
            .file_io(file_io)
            .runtime(loaded.runtime().clone())
            .readonly(true);
        if let Some(location) = loaded.metadata_location() {
            builder = builder.metadata_location(location);
        }
        builder.build()
    }
    async fn drop_table(&self, t: &iceberg::TableIdent) -> IResult<()> {
        self.inner.drop_table(t).await
    }
    async fn purge_table(&self, t: &iceberg::TableIdent) -> IResult<()> {
        self.inner.purge_table(t).await
    }
    async fn table_exists(&self, t: &iceberg::TableIdent) -> IResult<bool> {
        self.inner.table_exists(t).await
    }
    async fn rename_table(&self, s: &iceberg::TableIdent, d: &iceberg::TableIdent) -> IResult<()> {
        self.inner.rename_table(s, d).await
    }
    async fn register_table(
        &self,
        t: &iceberg::TableIdent,
        location: String,
    ) -> IResult<iceberg::table::Table> {
        self.inner.register_table(t, location).await
    }
    async fn update_table(&self, commit: iceberg::TableCommit) -> IResult<iceberg::table::Table> {
        self.inner.update_table(commit).await
    }
}

#[tokio::test]
async fn s3_client_a_second_statement_reuses_the_first_ones_provider() {
    let fixture = lake("s3_client", &[4]).await;
    let vending = Arc::new(VendingCatalog {
        inner: Arc::clone(&fixture.inner),
        providers: StdMutex::new(HashMap::new()),
        vended: AtomicUsize::new(0),
        factory: Arc::new(VendedFactory::default()),
    });
    let catalog = IcebergCatalog::from_catalog(
        Arc::clone(&vending) as Arc<dyn Catalog>,
        &config(),
        &SecretSource::from_env(),
    )
    .expect("catalog");
    let readers = ReaderCatalogs::seeded(OrgId::new(ORG), catalog);
    let engine: ReadEngine = AdHocEngine::new(
        Arc::new(BatchRuntime::new(64 * 1024 * 1024)),
        DirectoryCatalog::with_lake(LakeController, readers),
        NonZeroUsize::new(2).expect("two"),
    );
    let sql = format!("SELECT \"id\" FROM \"{LABEL}\"");

    let first = statement(&engine, &sql).await;
    let second = statement(&engine, &sql).await;

    assert_eq!(first, (0..4).collect::<Vec<i64>>());
    assert_eq!(second, first);
    assert_eq!(
        vending.vended.load(Ordering::SeqCst),
        1,
        "the second statement got a new provider, so a new object store client"
    );
}

#[test]
fn s3_client_kept_file_io_is_bounded_in_entries_and_idle_time() {
    use super::catalog::{KEPT_IDLE, KEPT_TABLES, KeptFileIo};
    use stair_bridge::LakeTableRef;

    let kept = KeptFileIo::default();
    let org = OrgId::new(ORG);
    let io = iceberg::io::FileIO::new_with_memory();
    let table = |n: usize| LakeTableRef {
        namespace: namespace_of(ORG),
        table: format!("t_{n}"),
    };
    let start = std::time::Instant::now();

    for n in 0..=KEPT_TABLES {
        kept.keep_at(start, &org, &table(n), &io);
    }
    assert_eq!(kept.len(), KEPT_TABLES, "one past the bound evicts one");
    kept.keep_at(start, &org, &table(0), &io);
    assert_eq!(
        kept.len(),
        KEPT_TABLES,
        "a table kept again takes no second entry"
    );

    kept.keep_at(
        start + KEPT_IDLE + std::time::Duration::from_secs(1),
        &org,
        &table(KEPT_TABLES + 1),
        &io,
    );
    assert_eq!(kept.len(), 1, "idle entries leave");
}
