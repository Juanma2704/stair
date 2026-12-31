// SPDX-License-Identifier: Apache-2.0
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use iceberg::io::{
    FileMetadata, FileRead, FileWrite, InputFile, ListEntry, MemoryStorage, OutputFile, Storage,
    StorageConfig, StorageFactory,
};
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, NestedField, PrimitiveType, Schema,
    Struct, Type,
};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::{
    Catalog, CatalogBuilder, Error, ErrorKind, Namespace, NamespaceIdent, TableCommit,
    TableCreation, TableIdent,
};
use stair_bridge::FakeStore;
use stair_bridge::{
    CatalogName, IcebergAuth, IcebergCatalog, IcebergConfig, IcebergError, S3Storage, SecretSource,
};
use stair_log::{Partition, Position};

use super::commit::{
    Batch, DroppedRewrite, Outcome, apply_rewrite, apply_schema, commit_batch, delete_dropped,
};
use super::compact::{Rewrite, live_files};
use super::shape::SchemaChange;
use super::stop::LakeStop;
use super::watermark::{BatchRange, WATERMARK_KEY, WRITER_FORMAT_KEY, Watermark};

type IResult<T> = iceberg::Result<T>;

enum Fault {
    /// The commit does not apply and the reply is an error.
    Refuse,
    /// The commit applies and the reply is lost.
    LoseReply,
    /// Another writer commits `W` first; ours is then refused by the catalog.
    Foreign(Watermark),
}

/// The fork's in-memory catalog behind a script of faults for `update_table`.
#[derive(Debug)]
struct Faulty {
    inner: Arc<dyn Catalog>,
    script: Mutex<VecDeque<Fault>>,
    calls: Arc<AtomicUsize>,
    plain: IcebergCatalog,
}

impl std::fmt::Debug for Fault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Fault")
    }
}

#[async_trait]
impl Catalog for Faulty {
    async fn list_namespaces(&self, p: Option<&NamespaceIdent>) -> IResult<Vec<NamespaceIdent>> {
        self.inner.list_namespaces(p).await
    }
    async fn create_namespace(
        &self,
        n: &NamespaceIdent,
        props: HashMap<String, String>,
    ) -> IResult<Namespace> {
        self.inner.create_namespace(n, props).await
    }
    async fn get_namespace(&self, n: &NamespaceIdent) -> IResult<Namespace> {
        self.inner.get_namespace(n).await
    }
    async fn namespace_exists(&self, n: &NamespaceIdent) -> IResult<bool> {
        self.inner.namespace_exists(n).await
    }
    async fn update_namespace(
        &self,
        n: &NamespaceIdent,
        props: HashMap<String, String>,
    ) -> IResult<()> {
        self.inner.update_namespace(n, props).await
    }
    async fn drop_namespace(&self, n: &NamespaceIdent) -> IResult<()> {
        self.inner.drop_namespace(n).await
    }
    async fn list_tables(&self, n: &NamespaceIdent) -> IResult<Vec<TableIdent>> {
        self.inner.list_tables(n).await
    }
    async fn create_table(&self, n: &NamespaceIdent, c: TableCreation) -> IResult<Table> {
        self.inner.create_table(n, c).await
    }
    async fn load_table(&self, t: &TableIdent) -> IResult<Table> {
        self.inner.load_table(t).await
    }
    async fn drop_table(&self, t: &TableIdent) -> IResult<()> {
        self.inner.drop_table(t).await
    }
    async fn purge_table(&self, t: &TableIdent) -> IResult<()> {
        self.inner.purge_table(t).await
    }
    async fn table_exists(&self, t: &TableIdent) -> IResult<bool> {
        self.inner.table_exists(t).await
    }
    async fn rename_table(&self, s: &TableIdent, d: &TableIdent) -> IResult<()> {
        self.inner.rename_table(s, d).await
    }
    async fn register_table(&self, t: &TableIdent, loc: String) -> IResult<Table> {
        self.inner.register_table(t, loc).await
    }
    async fn update_table(&self, commit: TableCommit) -> IResult<Table> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let fault = self.script.lock().expect("lock").pop_front();
        match fault {
            None => self.inner.update_table(commit).await,
            Some(Fault::Refuse) => Err(Error::new(ErrorKind::CatalogCommitConflicts, "refused")),
            Some(Fault::LoseReply) => {
                self.inner.update_table(commit).await?;
                Err(Error::new(ErrorKind::Unexpected, "reply lost"))
            }
            Some(Fault::Foreign(w)) => {
                let table = self.inner.load_table(commit.identifier()).await?;
                append_with_w(&self.plain, &table, "memory://wh/foreign", &w)
                    .await
                    .map_err(|e| Error::new(ErrorKind::Unexpected, e.to_string()))?;
                self.inner.update_table(commit).await
            }
        }
    }
}

/// The fork's memory storage, counting every object read (`exists`, `metadata`, `read`,
/// `reader`) so a test can see what a commit loads.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
struct CountingStorage {
    inner: MemoryStorage,
    #[serde(skip)]
    reads: Arc<AtomicUsize>,
}

impl CountingStorage {
    fn read_once(&self) {
        self.reads.fetch_add(1, Ordering::SeqCst);
    }
}

#[async_trait]
#[typetag::serde]
impl Storage for CountingStorage {
    async fn exists(&self, path: &str) -> IResult<bool> {
        self.read_once();
        self.inner.exists(path).await
    }
    async fn metadata(&self, path: &str) -> IResult<FileMetadata> {
        self.read_once();
        self.inner.metadata(path).await
    }
    async fn read(&self, path: &str) -> IResult<Bytes> {
        self.read_once();
        self.inner.read(path).await
    }
    async fn reader(&self, path: &str) -> IResult<Box<dyn FileRead>> {
        self.read_once();
        self.inner.reader(path).await
    }
    async fn write(&self, path: &str, bs: Bytes) -> IResult<()> {
        self.inner.write(path, bs).await
    }
    async fn writer(&self, path: &str) -> IResult<Box<dyn FileWrite>> {
        self.inner.writer(path).await
    }
    async fn delete(&self, path: &str) -> IResult<()> {
        self.inner.delete(path).await
    }
    async fn delete_prefix(&self, path: &str) -> IResult<()> {
        self.inner.delete_prefix(path).await
    }
    async fn delete_stream(&self, paths: BoxStream<'static, String>) -> IResult<()> {
        self.inner.delete_stream(paths).await
    }
    async fn list(
        &self,
        path: &str,
        recursive: bool,
    ) -> IResult<BoxStream<'static, IResult<ListEntry>>> {
        self.inner.list(path, recursive).await
    }
    fn new_input(&self, path: &str) -> IResult<InputFile> {
        Ok(InputFile::new(Arc::new(self.clone()), path.to_owned()))
    }
    fn new_output(&self, path: &str) -> IResult<OutputFile> {
        Ok(OutputFile::new(Arc::new(self.clone()), path.to_owned()))
    }
}

/// Hands every caller the same `CountingStorage`, so all of a catalog's reads are counted.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
struct CountingFactory {
    storage: CountingStorage,
}

#[typetag::serde]
impl StorageFactory for CountingFactory {
    fn build(&self, _config: &StorageConfig) -> IResult<Arc<dyn Storage>> {
        Ok(Arc::new(self.storage.clone()))
    }
}

fn pos(n: u64) -> Position {
    Position::new(
        Bytes::from_static(b"inst"),
        Bytes::copy_from_slice(&n.to_be_bytes()),
        Bytes::new(),
    )
    .expect("position")
}

fn data_file(path: &str) -> DataFile {
    DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(path.to_owned())
        .file_format(DataFileFormat::Parquet)
        .file_size_in_bytes(10)
        .record_count(1)
        .partition(Struct::empty())
        .partition_spec_id(0)
        .build()
        .expect("file")
}

fn range(parts: &[(u32, Option<u64>, u64)]) -> BatchRange {
    BatchRange {
        start: parts
            .iter()
            .map(|(i, s, _)| (Partition::new(*i), s.map(pos)))
            .collect(),
        end: parts
            .iter()
            .map(|(i, _, e)| (Partition::new(*i), pos(*e)))
            .collect(),
    }
}

fn watermark(parts: &[(u32, u64)]) -> Watermark {
    let r = BatchRange {
        start: Default::default(),
        end: parts
            .iter()
            .map(|(i, e)| (Partition::new(*i), pos(*e)))
            .collect(),
    };
    Watermark::default().advanced(&r)
}

async fn append_with_w(
    plain: &IcebergCatalog,
    table: &Table,
    path: &str,
    w: &Watermark,
) -> Result<Table, IcebergError> {
    plain
        .commit(table, |tx| {
            Ok(tx
                .fast_append()
                .add_data_files(vec![data_file(path)])
                .set_snapshot_properties(w.summary())
                .apply(tx)?)
        })
        .await
}

fn set_property(tx: Transaction, key: &str, value: String) -> Result<Transaction, IcebergError> {
    Ok(tx
        .update_table_properties()
        .set(key.to_owned(), value)
        .apply(tx)?)
}

struct Fixture {
    catalog: IcebergCatalog,
    inner: Arc<dyn Catalog>,
    table: Table,
    calls: Arc<AtomicUsize>,
    faults: Arc<Faulty>,
    plain: IcebergCatalog,
    /// Object reads through the catalog's storage.
    reads: Arc<AtomicUsize>,
}

impl Fixture {
    fn script(&self, faults: impl IntoIterator<Item = Fault>) {
        self.faults.script.lock().expect("lock").extend(faults);
    }
}

async fn fixture() -> Fixture {
    let factory = CountingFactory::default();
    let reads = Arc::clone(&factory.storage.reads);
    let memory = MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(factory))
        .load(
            "memory",
            HashMap::from([(
                MEMORY_CATALOG_WAREHOUSE.to_owned(),
                "memory://wh".to_owned(),
            )]),
        )
        .await
        .expect("memory");
    let inner: Arc<dyn Catalog> = Arc::new(memory);
    let ns = NamespaceIdent::new("ns".to_owned());
    inner
        .create_namespace(&ns, HashMap::new())
        .await
        .expect("ns");
    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::optional(1, "c1", Type::Primitive(PrimitiveType::Long)).into(),
        ])
        .build()
        .expect("schema");
    let table = inner
        .create_table(
            &ns,
            TableCreation::builder()
                .name("t".to_owned())
                .schema(schema)
                .properties(HashMap::from([(
                    "commit.retry.num-retries".to_owned(),
                    "0".to_owned(),
                )]))
                .build(),
        )
        .await
        .expect("table");
    let calls = Arc::new(AtomicUsize::new(0));
    let config = IcebergConfig::new(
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
    .expect("config");
    let plain =
        IcebergCatalog::from_catalog(Arc::clone(&inner), &config, &SecretSource::from_env())
            .expect("plain catalog");
    let faults = Arc::new(Faulty {
        inner: Arc::clone(&inner),
        script: Mutex::default(),
        calls: Arc::clone(&calls),
        plain: plain.clone(),
    });
    let catalog = IcebergCatalog::from_catalog(
        Arc::clone(&faults) as Arc<dyn Catalog>,
        &config,
        &SecretSource::from_env(),
    )
    .expect("catalog");
    Fixture {
        catalog,
        inner,
        table,
        calls,
        faults,
        plain,
        reads,
    }
}

fn batch(path: &str, r: BatchRange) -> Batch {
    Batch {
        keys: Vec::new(),
        files: vec![data_file(path)],
        range: r,
        top: None,
    }
}

async fn head_w(f: &Fixture) -> Watermark {
    let t = f
        .inner
        .load_table(f.table.identifier())
        .await
        .expect("load");
    Watermark::from_head(&t).expect("w")
}

#[tokio::test(start_paused = true)]
async fn lake_commit_lost_reply_gives_skipped() {
    let f = fixture().await;
    f.script([Fault::LoseReply]);
    let (mut table, mut w) = (f.table.clone(), Watermark::default());

    let out = commit_batch(
        &f.catalog,
        &mut table,
        &mut w,
        batch("memory://wh/a", range(&[(0, None, 5)])),
    )
    .await
    .expect("commit");

    assert_eq!(out, Outcome::Skipped);
    assert_eq!(w, watermark(&[(0, 5)]));
    assert_eq!(
        f.calls.load(Ordering::SeqCst),
        1,
        "the landed batch is not re-sent"
    );
}

/// WV1: an append-only commit does not read the manifests already at the head, so its reads
/// stay flat as manifests pile up (one per commit, no compaction here).
#[tokio::test(start_paused = true)]
async fn lake_commit_reads_stay_flat_as_manifests_grow() {
    let f = fixture().await;
    let (mut table, mut w) = (f.table.clone(), Watermark::default());
    let mut reads_per_commit = Vec::new();
    for n in 1..=12u64 {
        let before = f.reads.load(Ordering::SeqCst);
        let r = range(&[(0, (n > 1).then(|| n - 1), n)]);
        let out = commit_batch(
            &f.catalog,
            &mut table,
            &mut w,
            batch(&format!("memory://wh/f{n}"), r),
        )
        .await
        .expect("commit");
        assert_eq!(out, Outcome::Committed);
        reads_per_commit.push(f.reads.load(Ordering::SeqCst) - before);
    }

    assert!(
        reads_per_commit[11] <= reads_per_commit[1],
        "commit 12 read more than commit 2: {reads_per_commit:?}"
    );
}

/// WV2: with the fork's duplicate check off, a commit whose reply is lost still lands once:
/// the retry sees `W` at the batch end and skips.
#[tokio::test(start_paused = true)]
async fn lake_commit_reads_lost_reply_lands_the_batch_once() {
    let f = fixture().await;
    f.script([Fault::LoseReply]);
    let (mut table, mut w) = (f.table.clone(), Watermark::default());

    let out = commit_batch(
        &f.catalog,
        &mut table,
        &mut w,
        batch("memory://wh/a", range(&[(0, None, 5)])),
    )
    .await
    .expect("commit");

    assert_eq!(out, Outcome::Skipped);
    let head = f
        .inner
        .load_table(f.table.identifier())
        .await
        .expect("load");
    let (files, _) = live_files(&head).await.expect("live files");
    let paths: Vec<&str> = files.iter().map(DataFile::file_path).collect();
    assert_eq!(paths, ["memory://wh/a"], "the batch is in the head once");
}

#[tokio::test(start_paused = true)]
async fn lake_commit_refusal_with_unmoved_w_recommits() {
    let f = fixture().await;
    f.script([Fault::Refuse]);
    let (mut table, mut w) = (f.table.clone(), Watermark::default());

    let out = commit_batch(
        &f.catalog,
        &mut table,
        &mut w,
        batch("memory://wh/a", range(&[(0, None, 5)])),
    )
    .await
    .expect("commit");

    assert_eq!(out, Outcome::Committed);
    assert_eq!(head_w(&f).await, watermark(&[(0, 5)]));
}

#[tokio::test(start_paused = true)]
async fn lake_commit_foreign_w_first_fences_and_keeps_the_foreign_head() {
    let f = fixture().await;
    let foreign = watermark(&[(0, 99)]);
    f.script([Fault::Foreign(foreign.clone())]);
    let (mut table, mut w) = (f.table.clone(), Watermark::default());

    let err = commit_batch(
        &f.catalog,
        &mut table,
        &mut w,
        batch("memory://wh/a", range(&[(0, None, 5)])),
    )
    .await
    .expect_err("fenced");

    assert!(matches!(err, LakeStop::Fenced { .. }), "{err:?}");
    assert_eq!(head_w(&f).await, foreign, "the foreign snapshot stays head");
}

#[tokio::test(start_paused = true)]
async fn lake_commit_mixed_w_is_fenced() {
    let f = fixture().await;
    // partition 0 already at our end, partition 1 still at our start
    f.script([Fault::Foreign(watermark(&[(0, 5), (1, 2)]))]);
    let (mut table, mut w) = (f.table.clone(), watermark(&[(1, 2)]));
    let r = range(&[(0, None, 5), (1, Some(2), 6)]);

    let err = commit_batch(&f.catalog, &mut table, &mut w, batch("memory://wh/a", r))
        .await
        .expect_err("fenced");

    assert!(matches!(err, LakeStop::Fenced { .. }), "{err:?}");
}

#[tokio::test(start_paused = true)]
async fn lake_commit_two_refusals_then_accepted_is_committed_in_three_calls() {
    let f = fixture().await;
    f.script([Fault::Refuse, Fault::Refuse]);
    let (mut table, mut w) = (f.table.clone(), Watermark::default());

    let out = commit_batch(
        &f.catalog,
        &mut table,
        &mut w,
        batch("memory://wh/a", range(&[(0, None, 5)])),
    )
    .await
    .expect("commit");

    assert_eq!(out, Outcome::Committed);
    assert_eq!(f.calls.load(Ordering::SeqCst), 3);
}

#[tokio::test(start_paused = true)]
async fn lake_commit_three_refusals_stop_retryable_after_exactly_three_calls() {
    let f = fixture().await;
    f.script([Fault::Refuse, Fault::Refuse, Fault::Refuse]);
    let (mut table, mut w) = (f.table.clone(), Watermark::default());

    let err = commit_batch(
        &f.catalog,
        &mut table,
        &mut w,
        batch("memory://wh/a", range(&[(0, None, 5)])),
    )
    .await
    .expect_err("retryable");

    assert!(matches!(err, LakeStop::Retryable(_)), "{err:?}");
    assert_eq!(f.calls.load(Ordering::SeqCst), 3);
}

#[tokio::test(start_paused = true)]
async fn lake_commit_w_is_in_the_head_summary_and_the_table_property() {
    let f = fixture().await;
    let (mut table, mut w) = (f.table.clone(), Watermark::default());
    commit_batch(
        &f.catalog,
        &mut table,
        &mut w,
        batch("memory://wh/a", range(&[(0, None, 5)])),
    )
    .await
    .expect("commit");

    let summary = table
        .metadata()
        .current_snapshot()
        .expect("head")
        .summary()
        .additional_properties
        .clone();
    for key in [WATERMARK_KEY, WRITER_FORMAT_KEY] {
        assert_eq!(
            summary.get(key),
            table.metadata().properties().get(key),
            "{key}"
        );
        assert!(summary.contains_key(key), "{key}");
    }
}

#[tokio::test(start_paused = true)]
async fn lake_commit_from_head_prefers_the_summary_over_the_property() {
    let f = fixture().await;
    assert_eq!(
        Watermark::from_head(&f.table).expect("empty"),
        Watermark::default()
    );

    let (mut table, mut w) = (f.table.clone(), Watermark::default());
    commit_batch(
        &f.catalog,
        &mut table,
        &mut w,
        batch("memory://wh/a", range(&[(0, None, 5)])),
    )
    .await
    .expect("commit");
    let drift = watermark(&[(0, 77)]).summary()[WATERMARK_KEY].clone();
    let drifted = f
        .plain
        .commit(&table, |tx| set_property(tx, WATERMARK_KEY, drift))
        .await
        .expect("set property");

    assert_eq!(
        Watermark::from_head(&drifted).expect("w"),
        watermark(&[(0, 5)])
    );
}

#[tokio::test(start_paused = true)]
async fn lake_commit_an_unparsable_w_is_a_watermark_error() {
    let f = fixture().await;
    let bad = f
        .plain
        .commit(&f.table, |tx| {
            set_property(tx, WATERMARK_KEY, "not json".to_owned())
        })
        .await
        .expect("set property");
    assert!(Watermark::from_head(&bad).is_err());
}

async fn two_files_table(f: &Fixture) -> (Table, Watermark) {
    let (mut table, mut w) = (f.table.clone(), Watermark::default());
    commit_batch(
        &f.catalog,
        &mut table,
        &mut w,
        batch("memory://wh/a", range(&[(0, None, 5)])),
    )
    .await
    .expect("commit");
    (table, w)
}

fn rewrite_over(table: &Table, removed: DataFile, added: DataFile) -> Rewrite {
    let head = table.metadata().current_snapshot().expect("head");
    Rewrite::Files {
        added: vec![added],
        removed: vec![removed],
        moved: Vec::new(),
        start: head.snapshot_id(),
        start_sequence: head.sequence_number(),
    }
}

async fn write(table: &Table, path: &str) {
    table
        .file_io()
        .new_output(path)
        .expect("out")
        .write(Bytes::from_static(b"x"))
        .await
        .expect("write");
}

#[tokio::test(start_paused = true)]
async fn lake_commit_failed_file_rewrite_keeps_files_until_the_next_ingest_commit() {
    let f = fixture().await;
    let (mut table, mut w) = two_files_table(&f).await;
    write(&table, "memory://wh/compacted").await;
    let mut dropped: Vec<DroppedRewrite> = vec![];
    f.script([Fault::Refuse]);
    let rewrite = rewrite_over(
        &table,
        data_file("memory://wh/a"),
        data_file("memory://wh/compacted"),
    );
    apply_rewrite::<FakeStore>(&f.catalog, &mut table, rewrite, &mut dropped, None)
        .await
        .expect("rewrite");
    assert_eq!(dropped.len(), 1, "the group is dropped");
    assert!(
        table
            .file_io()
            .exists("memory://wh/compacted")
            .await
            .expect("exists")
    );

    commit_batch(
        &f.catalog,
        &mut table,
        &mut w,
        batch("memory://wh/b", range(&[(0, Some(5), 9)])),
    )
    .await
    .expect("next ingest");
    delete_dropped(&table, &mut dropped).await;

    assert!(dropped.is_empty());
    assert!(
        !table
            .file_io()
            .exists("memory://wh/compacted")
            .await
            .expect("exists")
    );
}

#[tokio::test(start_paused = true)]
async fn lake_commit_a_rewrite_that_landed_with_a_lost_reply_deletes_nothing() {
    let f = fixture().await;
    let (mut table, mut w) = two_files_table(&f).await;
    write(&table, "memory://wh/compacted").await;
    let mut dropped: Vec<DroppedRewrite> = vec![];
    f.script([Fault::LoseReply]);

    let rewrite = rewrite_over(
        &table,
        data_file("memory://wh/a"),
        data_file("memory://wh/compacted"),
    );
    apply_rewrite::<FakeStore>(&f.catalog, &mut table, rewrite, &mut dropped, None)
        .await
        .expect("rewrite");

    assert!(
        dropped.is_empty(),
        "the reload found the preset snapshot id"
    );
    commit_batch(
        &f.catalog,
        &mut table,
        &mut w,
        batch("memory://wh/b", range(&[(0, Some(5), 9)])),
    )
    .await
    .expect("next ingest");
    delete_dropped(&table, &mut dropped).await;
    assert!(
        table
            .file_io()
            .exists("memory://wh/compacted")
            .await
            .expect("exists")
    );
}

#[tokio::test(start_paused = true)]
async fn lake_commit_a_manifest_rewrite_keeps_w_and_the_property() {
    let f = fixture().await;
    let (mut table, mut w) = two_files_table(&f).await;
    commit_batch(
        &f.catalog,
        &mut table,
        &mut w,
        batch("memory://wh/b", range(&[(0, Some(5), 9)])),
    )
    .await
    .expect("second");
    let before = Watermark::from_head(&table).expect("w");
    let property = table.metadata().properties().get(WATERMARK_KEY).cloned();
    let head_before = table.metadata().current_snapshot_id();
    let mut dropped = vec![];

    let start = head_before.expect("head");
    apply_rewrite::<FakeStore>(
        &f.catalog,
        &mut table,
        Rewrite::Manifests { start },
        &mut dropped,
        None,
    )
    .await
    .expect("rewrite");

    assert!(dropped.is_empty(), "a manifest rewrite never records files");
    assert_eq!(Watermark::from_head(&table).expect("w"), before);
    assert_eq!(
        table.metadata().properties().get(WATERMARK_KEY),
        property.as_ref()
    );
}

fn add_column(id: i32) -> SchemaChange {
    SchemaChange::Update {
        add: vec![(format!("c{id}"), Type::Primitive(PrimitiveType::Long))],
        drop: vec![],
    }
}

#[tokio::test(start_paused = true)]
async fn lake_commit_apply_schema_with_a_lost_reply_is_ok() {
    let f = fixture().await;
    f.script([Fault::LoseReply]);
    let mut table = f.table.clone();

    apply_schema(&f.catalog, &mut table, add_column(5), &[])
        .await
        .expect("landed");

    assert!(
        table
            .metadata()
            .current_schema()
            .field_by_name("c5")
            .is_some()
    );
}

#[tokio::test(start_paused = true)]
async fn lake_commit_apply_schema_that_did_not_land_is_retryable() {
    let f = fixture().await;
    f.script([Fault::Refuse]);
    let mut table = f.table.clone();

    let err = apply_schema(&f.catalog, &mut table, add_column(5), &[])
        .await
        .expect_err("not landed");

    assert!(matches!(err, LakeStop::Retryable(_)), "{err:?}");
}

#[tokio::test(start_paused = true)]
async fn lake_commit_apply_schema_with_no_change_commits_nothing() {
    let f = fixture().await;
    let mut table = f.table.clone();
    apply_schema(&f.catalog, &mut table, SchemaChange::None, &[])
        .await
        .expect("ok");
    assert_eq!(f.calls.load(Ordering::SeqCst), 0);
}
