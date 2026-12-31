// SPDX-License-Identifier: Apache-2.0
//! The S3 half of the file service: `S3Blobs` wearing the `stair-files` trait (Phase 15 PD2).
//!
//! `stair-files` must not depend on bridge `s3`, and bridge must not depend on `stair-files`,
//! so the orphan rule leaves a newtype here that forwards.

use std::time::Duration;

use async_trait::async_trait;
use stair_bridge::{Presigned, S3Blobs, S3Fault};
use stair_files::{BlobError, BlobKey, BlobStore, SignedUrl};

pub struct FilesStore(pub S3Blobs);

fn blob_error(fault: S3Fault) -> BlobError {
    match fault {
        S3Fault::Unavailable(reason) => BlobError::Unavailable(reason),
        S3Fault::Refused(reason) => BlobError::Refused(reason),
    }
}

fn signed(method: &'static str, presigned: Presigned) -> SignedUrl {
    SignedUrl {
        method,
        url: presigned.url,
        headers: presigned.headers,
        expires_at: presigned.expires_at,
    }
}

#[async_trait]
impl BlobStore for FilesStore {
    async fn head(&self, key: &BlobKey) -> Result<Option<u64>, BlobError> {
        self.0.head(key.as_str()).await.map_err(blob_error)
    }

    async fn presign_put(
        &self,
        key: &BlobKey,
        size: u64,
        ttl: Duration,
    ) -> Result<SignedUrl, BlobError> {
        let presigned = self
            .0
            .presign_put(key.as_str(), size, ttl)
            .await
            .map_err(blob_error)?;
        Ok(signed("PUT", presigned))
    }

    async fn presign_get(&self, key: &BlobKey, ttl: Duration) -> Result<SignedUrl, BlobError> {
        let presigned = self
            .0
            .presign_get(key.as_str(), ttl)
            .await
            .map_err(blob_error)?;
        Ok(signed("GET", presigned))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_two_faults_keep_their_split() {
        assert_eq!(
            blob_error(S3Fault::Unavailable("x".into())),
            BlobError::Unavailable("x".into())
        );
        assert_eq!(
            blob_error(S3Fault::Refused("y".into())),
            BlobError::Refused("y".into())
        );
    }
}
