// SPDX-License-Identifier: Apache-2.0
//! The S3 boundary: [`BlobStore`] and the one key constructor (F2).

use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use stair_table::OrgId;
use uuid::Uuid;

/// `orgs/{org}/blobs/{version}`. Only [`BlobKey::new`] builds one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlobKey(String);

impl BlobKey {
    /// The version is in hyphenated lowercase. Org ids contain no `/`.
    pub fn new(org: &OrgId, version: Uuid) -> Self {
        Self(format!(
            "orgs/{}/blobs/{}",
            org.as_str(),
            version.hyphenated()
        ))
    }

    /// F2: `stored` is exactly this key.
    pub fn matches(&self, stored: &str) -> bool {
        self.0 == stored
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum BlobError {
    /// 5xx, timeout, connection or credential-fetch failure. Retry may succeed.
    #[error("store unavailable: {0}")]
    Unavailable(String),
    /// 403, 400, a missing bucket, or any other non-404 4xx. Retry will not succeed.
    #[error("store refused: {0}")]
    Refused(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SignedUrl {
    /// `PUT` or `GET`.
    pub method: &'static str,
    pub url: String,
    /// The client must send these exactly.
    pub headers: Vec<(String, String)>,
    pub expires_at: SystemTime,
}

impl SignedUrl {
    /// `2026-12-06T10:15:00Z`: RFC 3339 UTC with whole seconds.
    pub fn expires_at_rfc3339(&self) -> String {
        chrono::DateTime::<chrono::Utc>::from(self.expires_at)
            .format("%Y-%m-%dT%H:%M:%SZ")
            .to_string()
    }
}

#[async_trait]
pub trait BlobStore: Send + Sync + 'static {
    /// `Ok(None)` when the key holds no object.
    async fn head(&self, key: &BlobKey) -> Result<Option<u64>, BlobError>;
    /// Signs PUT with `Content-Length: size` and `If-None-Match: *` as signed headers.
    async fn presign_put(
        &self,
        key: &BlobKey,
        size: u64,
        ttl: Duration,
    ) -> Result<SignedUrl, BlobError>;
    async fn presign_get(&self, key: &BlobKey, ttl: Duration) -> Result<SignedUrl, BlobError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_key_is_org_and_hyphenated_lowercase_version() {
        let version = Uuid::from_u128(0xABCD_EF01_2345_6789_ABCD_EF01_2345_6789);
        let key = BlobKey::new(&OrgId::new("acme"), version);
        assert_eq!(
            key.as_str(),
            "orgs/acme/blobs/abcdef01-2345-6789-abcd-ef0123456789"
        );
        assert!(key.matches("orgs/acme/blobs/abcdef01-2345-6789-abcd-ef0123456789"));
        assert!(!key.matches("orgs/other/blobs/abcdef01-2345-6789-abcd-ef0123456789"));
        assert!(!key.matches("orgs/acme/blobs/ABCDEF01-2345-6789-ABCD-EF0123456789"));
    }

    #[test]
    fn expiry_renders_whole_second_rfc3339() {
        let url = SignedUrl {
            method: "GET",
            url: String::new(),
            headers: Vec::new(),
            expires_at: SystemTime::UNIX_EPOCH + Duration::from_secs(1_796_552_100),
        };
        assert_eq!(url.expires_at_rfc3339(), "2026-12-06T10:15:00Z");
    }
}
