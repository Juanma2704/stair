// SPDX-License-Identifier: Apache-2.0
use async_trait::async_trait;

/// Hook asked whether a credential may read an org.
///
/// Held as `Arc<dyn Authorizer>` — never `Option`. [`AllowAll`] is the
/// unauthenticated plug.
#[async_trait]
pub trait Authorizer: Send + Sync + 'static {
    /// `credential` is the raw `authorization` metadata value. It is not parsed.
    async fn authorize(&self, org: &str, credential: Option<&str>) -> Result<(), AuthzError>;
}

/// Authorizer failure. Mapped to a gRPC code by the RPC error renderer.
#[derive(Debug, thiserror::Error)]
pub enum AuthzError {
    /// No usable credential.
    #[error("unauthenticated")]
    Unauthenticated,
    /// Credential does not permit this org.
    #[error("permission denied")]
    PermissionDenied,
    /// The authorizer could not be reached. This is not a denial.
    #[error("authorizer unavailable: {detail}")]
    Unavailable {
        /// Why the authorizer was unreachable.
        detail: String,
    },
}

/// Authorizes every `(org, credential)` pair.
#[derive(Debug)]
pub struct AllowAll;

#[async_trait]
impl Authorizer for AllowAll {
    async fn authorize(&self, _org: &str, _credential: Option<&str>) -> Result<(), AuthzError> {
        Ok(())
    }
}
