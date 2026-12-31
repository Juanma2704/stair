// SPDX-License-Identifier: Apache-2.0
//! A storage factory that counts what the Lake costs in object store requests (Lake read
//! tickets LR0): every storage client a `FileIO` builds, and every read, open and stat it
//! sends. Everything else passes straight to the factory it wraps.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use iceberg::Result;
use iceberg::io::{
    FileMetadata, FileRead, FileWrite, InputFile, ListEntry, OutputFile, Storage, StorageConfig,
    StorageCredentialProvider, StorageFactory,
};
use serde::{Deserialize, Serialize};

use crate::metrics::{FileRequest, file_request, storage_client};

/// Wraps `inner`; each storage it builds counts one client and its reads.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct CountedFactory {
    inner: Arc<dyn StorageFactory>,
}

impl CountedFactory {
    pub(crate) fn new(inner: Arc<dyn StorageFactory>) -> Self {
        Self { inner }
    }
}

#[typetag::serde(name = "stair_counted_storage_factory")]
impl StorageFactory for CountedFactory {
    fn build(&self, config: &StorageConfig) -> Result<Arc<dyn Storage>> {
        let inner = self.inner.build(config)?;
        storage_client();
        Ok(Arc::new(CountedStorage { inner }))
    }

    fn build_with_credentials(
        &self,
        config: &StorageConfig,
        credential_provider: Arc<dyn StorageCredentialProvider>,
    ) -> Result<Arc<dyn Storage>> {
        let inner = self
            .inner
            .build_with_credentials(config, credential_provider)?;
        storage_client();
        Ok(Arc::new(CountedStorage { inner }))
    }
}

/// One storage client; its input and output files hold this wrapper, so their reads count too.
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct CountedStorage {
    inner: Arc<dyn Storage>,
}

impl fmt::Debug for CountedStorage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CountedStorage")
            .field("inner", &self.inner)
            .finish()
    }
}

#[async_trait]
#[typetag::serde(name = "stair_counted_storage")]
impl Storage for CountedStorage {
    async fn exists(&self, path: &str) -> Result<bool> {
        file_request(FileRequest::Stat);
        self.inner.exists(path).await
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        file_request(FileRequest::Stat);
        self.inner.metadata(path).await
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        file_request(FileRequest::Read);
        self.inner.read(path).await
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        file_request(FileRequest::Open);
        self.inner.reader(path).await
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

#[cfg(test)]
mod tests {
    use super::*;
    use iceberg::io::{FileIOBuilder, MemoryStorageFactory};

    #[tokio::test]
    async fn counted_storage_counts_its_client_and_each_read() {
        crate::metrics::init();
        let io = FileIOBuilder::new(Arc::new(CountedFactory::new(Arc::new(
            MemoryStorageFactory,
        ))))
        .build();
        let clients = crate::metrics::storage_clients();
        let reads = crate::metrics::file_requests(FileRequest::Read);

        let output = io.new_output("memory://t/a").expect("output");
        output
            .write(Bytes::from_static(b"abc"))
            .await
            .expect("write");
        let read = io
            .new_input("memory://t/a")
            .expect("input")
            .read()
            .await
            .expect("read");

        assert_eq!(read.as_ref(), b"abc");
        assert!(crate::metrics::storage_clients() > clients);
        assert!(crate::metrics::file_requests(FileRequest::Read) > reads);
    }
}
