// SPDX-License-Identifier: Apache-2.0
//! LV3: manifest fetches and small-file reads run above the CPU count, and never above their
//! bounds. A storage fake holds each read for a moment and records how many were in flight.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::stream::BoxStream;
use iceberg::io::{
    FileMetadata, FileRead, FileWrite, InputFile, ListEntry, LocalFsStorage, OutputFile, Storage,
    StorageConfig, StorageFactory,
};
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, NestedField, PrimitiveType,
    Schema as IcebergSchema, Struct, Type,
};
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation};
use serde::{Deserialize, Serialize};

use super::*;

/// Reads in flight now, and the most ever seen.
#[derive(Debug, Default)]
struct InFlight {
    now: AtomicUsize,
    most: AtomicUsize,
}

impl InFlight {
    async fn hold(&self) {
        let now = self.now.fetch_add(1, Ordering::SeqCst) + 1;
        self.most.fetch_max(now, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(25)).await;
        self.now.fetch_sub(1, Ordering::SeqCst);
    }

    fn most(&self) -> usize {
        self.most.load(Ordering::SeqCst)
    }
}

#[derive(Debug, Default)]
struct Watched {
    /// Whole-file reads of manifests (`-m<n>.avro`).
    manifests: InFlight,
    /// Ranged readers opened on data files.
    opens: InFlight,
    /// Counting starts once the fixture is written.
    armed: std::sync::atomic::AtomicBool,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct WatchedFactory {
    #[serde(skip)]
    watched: Arc<Watched>,
}

#[typetag::serde(name = "stair_batch_test_watched_factory")]
impl StorageFactory for WatchedFactory {
    fn build(&self, _config: &StorageConfig) -> iceberg::Result<Arc<dyn Storage>> {
        Ok(Arc::new(WatchedStorage {
            inner: LocalFsStorage::new(),
            watched: Arc::clone(&self.watched),
        }))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct WatchedStorage {
    inner: LocalFsStorage,
    #[serde(skip)]
    watched: Arc<Watched>,
}

impl WatchedStorage {
    fn armed(&self) -> bool {
        self.watched.armed.load(Ordering::SeqCst)
    }
}

#[async_trait]
#[typetag::serde(name = "stair_batch_test_watched_storage")]
impl Storage for WatchedStorage {
    async fn exists(&self, path: &str) -> iceberg::Result<bool> {
        self.inner.exists(path).await
    }

    async fn metadata(&self, path: &str) -> iceberg::Result<FileMetadata> {
        self.inner.metadata(path).await
    }

    async fn read(&self, path: &str) -> iceberg::Result<Bytes> {
        if self.armed() && path.contains("-m") && path.ends_with(".avro") {
            self.watched.manifests.hold().await;
        }
        self.inner.read(path).await
    }

    async fn reader(&self, path: &str) -> iceberg::Result<Box<dyn FileRead>> {
        if self.armed() {
            self.watched.opens.hold().await;
        }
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

/// A scratch directory, removed when the test ends.
struct Scratch(std::path::PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn scratch(tag: &str) -> Scratch {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "lake_fetch_{tag}_{}_{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).expect("dir");
    Scratch(dir)
}

fn listed_file(n: usize) -> DataFile {
    DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(format!("file:///nowhere/f{n}.parquet"))
        .file_format(DataFileFormat::Parquet)
        .file_size_in_bytes(10)
        .record_count(1)
        .partition(Struct::empty())
        .partition_spec_id(0)
        .build()
        .expect("file")
}

/// A table of `manifests` fast appends, one listed (never written) data file each.
async fn many_manifests(dir: &std::path::Path, manifests: usize) -> (Table, Arc<Watched>) {
    let factory = WatchedFactory::default();
    let watched = Arc::clone(&factory.watched);
    let catalog = MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(factory))
        .load(
            "memory",
            HashMap::from([(
                MEMORY_CATALOG_WAREHOUSE.to_owned(),
                format!("file://{}", dir.display()),
            )]),
        )
        .await
        .expect("catalog");
    let ns = NamespaceIdent::new("ns".to_owned());
    catalog
        .create_namespace(&ns, HashMap::new())
        .await
        .expect("namespace");
    let schema = IcebergSchema::builder()
        .with_fields(vec![
            NestedField::optional(1, "c1", Type::Primitive(PrimitiveType::Long)).into(),
        ])
        .build()
        .expect("schema");
    let mut table = catalog
        .create_table(
            &ns,
            TableCreation::builder()
                .name("t".to_owned())
                .schema(schema)
                .build(),
        )
        .await
        .expect("table");
    for n in 0..manifests {
        let tx = Transaction::new(&table);
        let tx = tx
            .fast_append()
            .add_data_files(vec![listed_file(n)])
            .apply(tx)
            .expect("append");
        table = tx.commit(&catalog).await.expect("commit");
    }
    (table, watched)
}

fn cpus() -> usize {
    std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fetch_concurrency_manifests_load_above_the_cpu_count_and_within_the_bound() {
    let dir = scratch("manifests");
    let manifests = 40;
    let (table, watched) = many_manifests(&dir.0, manifests).await;
    let snapshot_id = table.metadata().current_snapshot_id().expect("snapshot");
    watched.armed.store(true, Ordering::SeqCst);

    let tasks = plan_tasks(&table, snapshot_id, vec!["c1".to_owned()], None)
        .await
        .expect("plan");

    assert_eq!(tasks.len(), manifests);
    let most = watched.manifests.most();
    assert!(
        most > cpus().min(MANIFEST_FETCH_CONCURRENCY - 1),
        "{most} manifests in flight, CPU count {}",
        cpus()
    );
    assert!(
        most <= MANIFEST_FETCH_CONCURRENCY,
        "{most} manifests in flight, bound {MANIFEST_FETCH_CONCURRENCY}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fetch_concurrency_a_partition_of_small_files_opens_several_within_the_bound() {
    let dir = scratch("small_files");
    let factory = WatchedFactory::default();
    let watched = Arc::clone(&factory.watched);
    let table = crate::lake_filter::tests::bucketed_table_with(&dir.0, Arc::new(factory)).await;
    let snapshot_id = table.metadata().current_snapshot_id();
    let provider =
        LakeProvider::try_new(table, snapshot_id, &[(1, "id".to_owned())]).expect("try_new");
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let plan = provider
        .scan(&ctx.state(), None, &[], None)
        .await
        .expect("scan");
    assert_eq!(plan.properties().partitioning.partition_count(), 1);
    watched.armed.store(true, Ordering::SeqCst);

    let batches = datafusion::physical_plan::common::collect(
        plan.execute(0, ctx.task_ctx()).expect("execute"),
    )
    .await
    .expect("collect");

    let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(rows, 200, "every row once");
    let most = watched.opens.most();
    assert!(most > 1, "small files were opened one at a time");
    assert!(
        most <= SMALL_FILE_CONCURRENCY,
        "{most} files open at once, bound {SMALL_FILE_CONCURRENCY}"
    );
}

#[tokio::test]
async fn fetch_concurrency_a_large_file_keeps_its_partition_to_one_file_at_a_time() {
    let dir = scratch("large_file");
    let table = crate::lake_filter::tests::bucketed_table(&dir.0).await;
    let snapshot_id = table.metadata().current_snapshot_id().expect("snapshot");
    let mut tasks = plan_tasks(&table, snapshot_id, vec!["c1".to_owned()], None)
        .await
        .expect("plan");

    assert_eq!(file_concurrency(&tasks), SMALL_FILE_CONCURRENCY);
    assert_eq!(
        file_concurrency(&tasks[..1]),
        1,
        "one file needs no fan-out"
    );
    tasks[0].file_size_in_bytes = SMALL_FILE_BYTES + 1;
    assert_eq!(file_concurrency(&tasks), 1);
}
