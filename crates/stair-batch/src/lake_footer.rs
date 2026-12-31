// SPDX-License-Identifier: Apache-2.0
//! The Parquet footer cache of Lake scans (Lake read tickets LR7).
//!
//! The fork's `ArrowReader` reads each data file's footer again on every scan, one object store
//! round trip before any column chunk. It has no hook for a metadata cache, so the cache sits
//! under it: [`FooterFileIo`] wraps a table's file IO, and a ranged read that ends at the file's
//! size (from the scan task, never from the store) is a footer read and is kept. A column chunk
//! never ends at the file's size, because the footer follows it. Entries are keyed by path,
//! file size and range: an Iceberg data file is never rewritten in place, and a file replaced at
//! the same path with another size misses. Bounded in bytes.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::ops::Range;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use iceberg::io::{
    FileIO, FileIOBuilder, FileMetadata, FileRead, FileWrite, InputFile, ListEntry, OutputFile,
    Storage, StorageConfig, StorageFactory,
};
use iceberg::scan::FileScanTask;
use iceberg::{Error, ErrorKind, Result};
use serde::{Deserialize, Serialize};

/// Bytes of footers the process keeps (LR7). Unmeasured.
const FOOTER_CACHE_BYTES: usize = 32 * 1024 * 1024;
/// The largest single read kept. The fork prefetches 512 KiB from a file's end, so a file
/// smaller than that is read whole by its footer read.
const FOOTER_ENTRY_BYTES: usize = 1024 * 1024;

/// A path, the file's size in bytes, and the range read.
type FooterKey = (String, u64, u64, u64);

#[derive(Default)]
struct Footers {
    entries: HashMap<FooterKey, Bytes>,
    /// Insertion order, for eviction.
    order: VecDeque<FooterKey>,
    bytes: usize,
}

impl Footers {
    fn get(&self, key: &FooterKey) -> Option<Bytes> {
        self.entries.get(key).cloned()
    }

    fn put(&mut self, key: FooterKey, value: Bytes) {
        if value.len() > FOOTER_ENTRY_BYTES || self.entries.contains_key(&key) {
            return;
        }
        while self.bytes + value.len() > FOOTER_CACHE_BYTES {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            if let Some(gone) = self.entries.remove(&oldest) {
                self.bytes -= gone.len();
            }
        }
        self.bytes += value.len();
        self.order.push_back(key.clone());
        self.entries.insert(key, value);
    }
}

static FOOTERS: LazyLock<Mutex<Footers>> = LazyLock::new(Mutex::default);

/// Bytes the footer cache holds now.
#[cfg(test)]
pub(crate) fn footer_cache_bytes() -> usize {
    FOOTERS.lock().unwrap_or_else(PoisonError::into_inner).bytes
}

/// `file_io` whose footer reads of the files `tasks` name go through the footer cache. Every
/// read still uses `file_io`'s own storage and credentials.
pub(crate) fn footer_file_io(file_io: &FileIO, tasks: &[FileScanTask]) -> FileIO {
    let mut sizes = HashMap::new();
    for task in tasks {
        sizes.insert(task.data_file_path.clone(), task.file_size_in_bytes);
        for delete in &task.deletes {
            sizes.insert(delete.file_path.clone(), delete.file_size_in_bytes);
        }
    }
    FileIOBuilder::new(Arc::new(FooterFactory {
        inner: file_io.clone(),
        sizes: Arc::new(sizes),
    }))
    .build()
}

fn fresh_file_io() -> FileIO {
    FileIO::new_with_memory()
}

/// Builds the one [`FooterStorage`] of a wrapped file IO.
#[derive(Debug, Serialize, Deserialize)]
struct FooterFactory {
    #[serde(skip, default = "fresh_file_io")]
    inner: FileIO,
    #[serde(skip)]
    sizes: Arc<HashMap<String, u64>>,
}

#[typetag::serde(name = "stair_lake_footer_factory")]
impl StorageFactory for FooterFactory {
    fn build(&self, _config: &StorageConfig) -> Result<Arc<dyn Storage>> {
        Ok(Arc::new(FooterStorage {
            inner: self.inner.clone(),
            sizes: Arc::clone(&self.sizes),
        }))
    }
}

/// Reads through the wrapped file IO; ranged reads go through [`FooterRead`]. Read-only.
#[derive(Clone, Serialize, Deserialize)]
struct FooterStorage {
    #[serde(skip, default = "fresh_file_io")]
    inner: FileIO,
    #[serde(skip)]
    sizes: Arc<HashMap<String, u64>>,
}

impl fmt::Debug for FooterStorage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FooterStorage")
            .field("files", &self.sizes.len())
            .finish_non_exhaustive()
    }
}

fn read_only() -> Error {
    Error::new(
        ErrorKind::FeatureUnsupported,
        "a Lake scan's file IO only reads",
    )
}

#[async_trait]
#[typetag::serde(name = "stair_lake_footer_storage")]
impl Storage for FooterStorage {
    async fn exists(&self, path: &str) -> Result<bool> {
        self.inner.exists(path).await
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        self.inner.new_input(path)?.metadata().await
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        self.inner.new_input(path)?.read().await
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        let inner = self.inner.new_input(path)?.reader().await?;
        Ok(match self.sizes.get(path) {
            Some(&size) => Box::new(FooterRead {
                inner,
                path: path.to_owned(),
                size,
            }),
            None => inner,
        })
    }

    async fn write(&self, _path: &str, _bs: Bytes) -> Result<()> {
        Err(read_only())
    }

    async fn writer(&self, _path: &str) -> Result<Box<dyn FileWrite>> {
        Err(read_only())
    }

    async fn delete(&self, _path: &str) -> Result<()> {
        Err(read_only())
    }

    async fn delete_prefix(&self, _path: &str) -> Result<()> {
        Err(read_only())
    }

    async fn delete_stream(&self, _paths: BoxStream<'static, String>) -> Result<()> {
        Err(read_only())
    }

    async fn list(
        &self,
        _path: &str,
        _recursive: bool,
    ) -> Result<BoxStream<'static, Result<ListEntry>>> {
        Err(read_only())
    }

    fn new_input(&self, path: &str) -> Result<InputFile> {
        Ok(InputFile::new(Arc::new(self.clone()), path.to_owned()))
    }

    fn new_output(&self, _path: &str) -> Result<OutputFile> {
        Err(read_only())
    }
}

/// One open data file. A read that ends at the file's size is answered from the cache, or read
/// and kept.
struct FooterRead {
    inner: Box<dyn FileRead>,
    path: String,
    size: u64,
}

#[async_trait]
impl FileRead for FooterRead {
    async fn read(&self, range: Range<u64>) -> Result<Bytes> {
        if range.end != self.size {
            return self.inner.read(range).await;
        }
        let key = (self.path.clone(), self.size, range.start, range.end);
        let cached = FOOTERS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&key);
        if let Some(bytes) = cached {
            return Ok(bytes);
        }
        let bytes = self.inner.read(range).await?;
        FOOTERS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .put(key, bytes.clone());
        Ok(bytes)
    }
}

#[cfg(test)]
#[path = "lake_footer_tests.rs"]
pub(crate) mod tests;
