// SPDX-License-Identifier: Apache-2.0
//! LV8: a footer is kept by path and size, so a file replaced at the same path with another size
//! is read again; and a second scan of a table reads no footer from the store.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};

use datafusion::prelude::{SessionConfig, SessionContext};
use iceberg::io::LocalFsStorage;
use iceberg::table::Table;

use super::*;
use crate::lake::LakeProvider;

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
        "lake_footer_{tag}_{}_{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).expect("dir");
    Scratch(dir)
}

async fn planned(table: &Table) -> Vec<FileScanTask> {
    let snapshot_id = table.metadata().current_snapshot_id().expect("snapshot");
    crate::lake::plan_tasks(table, snapshot_id, vec!["c1".to_owned()], None)
        .await
        .expect("plan")
}

/// A scan task over `path` of `size` bytes: a planned task with its path and size replaced.
async fn task(path: &str, size: u64) -> FileScanTask {
    let dir = scratch("template");
    let table = crate::lake_filter::tests::bucketed_table(&dir.0).await;
    let mut task = planned(&table).await.swap_remove(0);
    task.data_file_path = path.to_owned();
    task.file_size_in_bytes = size;
    task.deletes.clear();
    task
}

async fn read_end(io: &FileIO, path: &str, size: u64) -> Bytes {
    io.new_input(path)
        .expect("input")
        .reader()
        .await
        .expect("reader")
        .read(0..size)
        .await
        .expect("read")
}

#[tokio::test]
async fn footer_cache_a_file_replaced_with_another_size_is_read_again() {
    let dir = scratch("replaced");
    let path = format!("file://{}/f.parquet", dir.0.display());
    let local = FileIO::new_with_fs();
    std::fs::write(dir.0.join("f.parquet"), b"old footer").expect("write");
    let old = footer_file_io(&local, &[task(&path, 10).await]);
    assert_eq!(read_end(&old, &path, 10).await.as_ref(), b"old footer");

    std::fs::write(dir.0.join("f.parquet"), b"a new longer footer").expect("rewrite");
    let new = footer_file_io(&local, &[task(&path, 19).await]);

    assert_eq!(
        read_end(&new, &path, 19).await.as_ref(),
        b"a new longer footer",
        "the old footer was used"
    );
}

#[tokio::test]
async fn footer_cache_a_read_that_does_not_end_at_the_file_size_is_never_kept() {
    let dir = scratch("middle");
    let path = format!("file://{}/f.parquet", dir.0.display());
    std::fs::write(dir.0.join("f.parquet"), b"0123456789").expect("write");
    let io = footer_file_io(&FileIO::new_with_fs(), &[task(&path, 10).await]);
    let reader = io
        .new_input(&path)
        .expect("input")
        .reader()
        .await
        .expect("reader");

    assert_eq!(reader.read(0..4).await.expect("read").as_ref(), b"0123");
    std::fs::write(dir.0.join("f.parquet"), b"abcdefghij").expect("rewrite");
    assert_eq!(reader.read(0..4).await.expect("read").as_ref(), b"abcd");
}

/// Every ranged read local storage sends, as (path, start, end).
#[derive(Debug, Default)]
pub(crate) struct Ranges(pub(crate) StdMutex<Vec<(String, u64, u64)>>);

#[derive(Debug, Default, Serialize, Deserialize)]
pub(crate) struct RangeFactory {
    #[serde(skip)]
    pub(crate) ranges: Arc<Ranges>,
}

#[typetag::serde(name = "stair_batch_test_range_factory")]
impl StorageFactory for RangeFactory {
    fn build(&self, _config: &StorageConfig) -> Result<Arc<dyn Storage>> {
        Ok(Arc::new(RangeStorage {
            inner: LocalFsStorage::new(),
            ranges: Arc::clone(&self.ranges),
        }))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct RangeStorage {
    inner: LocalFsStorage,
    #[serde(skip)]
    ranges: Arc<Ranges>,
}

struct RangeRead {
    inner: Box<dyn FileRead>,
    path: String,
    ranges: Arc<Ranges>,
}

#[async_trait]
impl FileRead for RangeRead {
    async fn read(&self, range: Range<u64>) -> Result<Bytes> {
        self.ranges
            .0
            .lock()
            .expect("ranges")
            .push((self.path.clone(), range.start, range.end));
        self.inner.read(range).await
    }
}

#[async_trait]
#[typetag::serde(name = "stair_batch_test_range_storage")]
impl Storage for RangeStorage {
    async fn exists(&self, path: &str) -> Result<bool> {
        self.inner.exists(path).await
    }
    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        self.inner.metadata(path).await
    }
    async fn read(&self, path: &str) -> Result<Bytes> {
        self.inner.read(path).await
    }
    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        Ok(Box::new(RangeRead {
            inner: self.inner.reader(path).await?,
            path: path.to_owned(),
            ranges: Arc::clone(&self.ranges),
        }))
    }
    async fn write(&self, path: &str, bs: Bytes) -> Result<()> {
        self.inner.write(path, bs).await
    }
    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        self.inner.writer(path).await
    }
    async fn delete(&self, path: &str) -> Result<()> {
        self.inner.delete(path).await
    }
    async fn delete_prefix(&self, path: &str) -> Result<()> {
        self.inner.delete_prefix(path).await
    }
    async fn delete_stream(&self, paths: BoxStream<'static, String>) -> Result<()> {
        self.inner.delete_stream(paths).await
    }
    async fn list(
        &self,
        path: &str,
        recursive: bool,
    ) -> Result<BoxStream<'static, Result<ListEntry>>> {
        self.inner.list(path, recursive).await
    }
    fn new_input(&self, path: &str) -> Result<InputFile> {
        Ok(InputFile::new(Arc::new(self.clone()), path.to_owned()))
    }
    fn new_output(&self, path: &str) -> Result<OutputFile> {
        Ok(OutputFile::new(Arc::new(self.clone()), path.to_owned()))
    }
}

async fn scan_all(provider: &LakeProvider) -> usize {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(2));
    let plan = datafusion::catalog::TableProvider::scan(provider, &ctx.state(), None, &[], None)
        .await
        .expect("scan");
    datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .expect("collect")
        .iter()
        .map(arrow::record_batch::RecordBatch::num_rows)
        .sum()
}

#[tokio::test]
async fn footer_cache_a_second_scan_reads_no_footer_from_the_store() {
    let dir = scratch("second_scan");
    let factory = RangeFactory::default();
    let ranges = Arc::clone(&factory.ranges);
    let table = crate::lake_filter::tests::bucketed_table_with(&dir.0, Arc::new(factory)).await;
    let snapshot_id = table.metadata().current_snapshot_id().expect("snapshot");
    let tasks = planned(&table).await;
    let sizes: HashMap<String, u64> = tasks
        .iter()
        .map(|t| (t.data_file_path.clone(), t.file_size_in_bytes))
        .collect();
    let provider =
        LakeProvider::try_new(table, Some(snapshot_id), &[(1, "id".to_owned())]).expect("try_new");
    let footer_reads = || {
        ranges
            .0
            .lock()
            .expect("ranges")
            .iter()
            .filter(|(path, _, end)| sizes.get(path) == Some(end))
            .count()
    };

    assert_eq!(scan_all(&provider).await, 200);
    let cold = footer_reads();
    assert_eq!(scan_all(&provider).await, 200);
    let warm = footer_reads() - cold;

    assert!(cold >= tasks.len(), "each file's footer read once: {cold}");
    assert_eq!(
        warm, 0,
        "the second scan read {warm} footers from the store"
    );
    assert!(footer_cache_bytes() > 0);
}
