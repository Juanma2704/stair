// SPDX-License-Identifier: Apache-2.0
//! S3 (or S3-compatible) storage settings shared by the Iceberg catalog and `PgLog`.

use std::fmt;

use serde::Deserialize;

use crate::secret::SecretRef;

/// S3 (or S3-compatible) storage for Stair-owned access.
///
/// `credentials: None` uses the ambient environment chain. There is no vended
/// variant in P4.1.
#[derive(Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct S3Storage {
    /// AWS region. Omit when the endpoint implies it.
    #[serde(default)]
    pub region: Option<String>,
    /// Custom endpoint (MinIO). Omit for AWS.
    #[serde(default)]
    pub endpoint: Option<String>,
    /// Path-style addressing. `true` for MinIO; default `false` (virtual-host).
    #[serde(default)]
    pub path_style: bool,
    /// Static keys. `None` = ambient chain.
    #[serde(default)]
    pub credentials: Option<S3Keys>,
}

impl fmt::Debug for S3Storage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3Storage")
            .field("region", &self.region)
            .field("endpoint", &self.endpoint)
            .field("path_style", &self.path_style)
            .finish_non_exhaustive()
    }
}

/// Static S3 access keys. Values are [`SecretRef`].
#[derive(Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct S3Keys {
    /// Access key id.
    pub access_key_id: SecretRef,
    /// Secret access key.
    pub secret_access_key: SecretRef,
}

impl fmt::Debug for S3Keys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3Keys").finish_non_exhaustive()
    }
}
